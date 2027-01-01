package io.traderspost.relay;

import io.traderspost.TradersPostAuthenticationException;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;

/** Who is there. Two sign-ins share only when they are for the same account and with the same permissions. */
final class People {
    final Relay.Builder with;
    final Api api;
    final Vault vault;
    final Times times;
    final Logger log;
    final Sessions sessions;
    /** It is its own lock. That of a member is taken after it, and that of a line after that. */
    private final Map<String, Member> members = new HashMap<>();
    /** What must end before the process does. */
    private final Set<Thread> working = ConcurrentHashMap.newKeySet();

    private final CountDownLatch stopping = new CountDownLatch(1);

    People(Relay.Builder with, Api api, Vault vault, Times times, Logger log) {
        this.with = with;
        this.api = api;
        this.vault = vault;
        this.times = times;
        this.log = log;
        this.sessions = new Sessions(api, vault, times, log, this::left);
    }

    boolean stopped() {
        return stopping.getCount() == 0;
    }

    /** Ends all live data, and waits until your own code has stopped. */
    void stop(Duration longest) throws InterruptedException {
        List<Member> all;
        synchronized (members) {
            stopping.countDown();
            all = List.copyOf(members.values());
        }
        all.forEach(member -> member.end(Ending.RESTART));
        var started = System.nanoTime();
        for (var thread : working) {
            var left = longest.minus(Times.since(started));
            if (!thread.join(left.isNegative() ? Duration.ZERO : left)) {
                log.error("The server stops, and something was still running: {}", thread.getName());
            }
        }
    }

    /** Runs something that must end before the process does. */
    Thread work(String what, Runnable run) {
        var thread = Thread.ofVirtual().name("traderspost-relay-" + what).unstarted(() -> {
            try {
                run.run();
            } catch (RuntimeException fault) {
                log.error("This server has a fault: {} ended for somebody", what, fault);
            } finally {
                working.remove(Thread.currentThread());
            }
        });
        working.add(thread);
        thread.start();

        return thread;
    }

    /** The person of a sign-in. */
    Member joined(Session who) {
        who.joining.lock();
        try {
            if (who.over) {
                throw Refused.signInEnded();
            }
            if (who.member != null) {
                return who.member;
            }
            var account = account(who);
            var key = account.id + " "
                    + String.join(" ", who.scopes.stream().sorted().toList());
            synchronized (members) {
                if (stopped()) {
                    throw Refused.notReady();
                }
                who.member = members.computeIfAbsent(key, ignored -> new Member(this, key, account.id, account.name));
                who.member.add(who);
            }

            return who.member;
        } finally {
            who.joining.unlock();
        }
    }

    private record Account(String id, String name) {}

    /** It is asked once for a sign-in, and is then in the store. */
    private Account account(Session who) {
        return vault.load(who.personAt(), Account.class).orElseGet(() -> {
            var asked = api.client(who::accessToken).account().get();
            var account = new Account(asked.getId(), asked.getName());
            vault.save(who.personAt(), account, who.ends);

            return account;
        });
    }

    /** For a server that is always on, which has nobody that waits for it. */
    void joinQuietly(Session who) {
        try {
            joined(who);
        } catch (TradersPostAuthenticationException over) {
            sessions.forget(who);
        } catch (RuntimeException failed) {
            if (!stopped()) {
                log.warn("Your own code does not run yet for somebody, and is tried again: {}", failed.getMessage());
            }
        }
    }

    /** Ends the live data of a sign-in. The other devices of the person go on, and nothing is left when there are none. */
    private void left(Session who) {
        Member member;
        who.joining.lock();
        try {
            member = who.member;
            who.member = null;
            who.over = true;
        } finally {
            who.joining.unlock();
        }
        if (member == null) {
            return;
        }
        boolean nobody;
        synchronized (members) {
            nobody = member.remove(who);
            if (nobody) {
                members.remove(member.key, member);
            }
        }
        member.disconnect(Ending.REMOVED, who);
        if (nobody) {
            member.end(Ending.REMOVED);
        }
    }

    /**
     * For a server that is always on: it finds everybody who is signed in, when it starts and then once a minute, as they may have signed in or out
     * in another process.
     */
    void watch() {
        try {
            do {
                try {
                    look();
                } catch (StoreFailed failed) {
                    log.warn("The store did not say who is signed in: {}", failed.getMessage());
                }
            } while (!stopping.await(times.checkEvery().toMillis(), TimeUnit.MILLISECONDS));
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    private void look() {
        // Those that are known before the store is asked: one that comes meanwhile is not gone.
        var gone = sessions.known();
        for (var key : vault.keys("session/")) {
            gone.remove(key);
            if (stopped()) {
                return;
            }
            sessions.find(key.substring("session/".length()), false).ifPresent(this::joinQuietly);
        }
        gone.values().forEach(sessions::drop);
    }
}
