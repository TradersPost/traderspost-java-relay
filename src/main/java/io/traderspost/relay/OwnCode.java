package io.traderspost.relay;

import io.traderspost.stream.StreamEvent;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;

/**
 * Your own code runs for a person while it is wanted, and in one process at a time. It has a thread and a queue of its own, so slow code holds up
 * nobody.
 */
final class OwnCode {
    /** What it may be behind. */
    private static final int BEHIND = 8192;

    /** Your own code while it runs. */
    private final class Run {
        final LinkedBlockingQueue<StreamEvent> heard = new LinkedBlockingQueue<>(BEHIND);
        private volatile boolean stopped;
        private Thread thread;

        void start() {
            thread = people.work("own-code", this::run);
        }

        /** Your code hears of it as an interrupt, as in all of Java. */
        void stop() {
            stopped = true;
            thread.interrupt();
        }

        private void run() {
            guard(() -> people.with.start.run(member));
            while (!stopped) {
                try {
                    var event = heard.take();
                    guard(() -> people.with.happened.happened(member, event));
                } catch (InterruptedException interrupted) {
                    // It must stop, or your code left this behind.
                }
            }
        }

        /** Keeps the server up when your own code fails. */
        private void guard(Work code) {
            try {
                code.run();
            } catch (Throwable failed) {
                if (!stopped) {
                    log.error("Your own code failed", failed);
                }
            }
        }
    }

    private interface Work {
        void run() throws Exception;
    }

    private final Member member;
    private final People people;
    private final Logger log;
    private final Semaphore changed = new Semaphore(0);
    private volatile Run running;
    /** Whether somebody here sees to it that it runs, in this process or another. It needs the lock of the member. */
    private boolean working;

    OwnCode(Member member) {
        this.member = member;
        this.people = member.people;
        this.log = people.log;
    }

    boolean runs() {
        return running != null;
    }

    /** Sees to it that it runs somewhere. It needs the lock of the member. */
    void need() {
        if (people.with.start != null && people.with.happened != null && !working && !member.over()) {
            working = true;
            people.work("claim", this::work);
        }
    }

    /** Looks at once whether it is still wanted. */
    void look() {
        changed.release();
    }

    void hear(StreamEvent event) {
        var run = running;
        if (run != null && !run.heard.offer(event)) {
            log.error("Your own code is too slow: a message of type {} was dropped", event.getType());
        }
    }

    /**
     * Goes on for as long as it is wanted. This process needs the claim. The others ask for the claim too, and get it when this one gives it back or
     * dies.
     */
    private void work() {
        var key = "own/" + Secret.hash(member.key);
        var holder = Secret.make();
        var claimed = 0L;
        while (true) {
            changed.drainPermits();
            if (!member.wanted()) {
                if (running != null) {
                    end(key, holder);
                }
                synchronized (member) {
                    // Somebody can have come since.
                    if (!member.wanted()) {
                        working = false;

                        return;
                    }
                }
            }
            var asked = System.nanoTime();
            var mine = false;
            try {
                mine = people.vault.claim(key, holder, people.times.claimLasts());
                claimed = mine ? asked : claimed;
            } catch (StoreFailed failed) {
                log.warn("The store did not say who runs your own code: {}", failed.getMessage());
                // Nobody else gets the claim before it is over. It stops while there is time to ask once more.
                var safe = people.times
                        .claimLasts()
                        .minus(people.times.claimEvery())
                        .minus(Times.STORE);
                mine = running != null && Times.since(claimed).compareTo(safe) < 0;
            }
            if (mine && running == null) {
                if (member.wanted()) {
                    begin();
                } else {
                    people.vault.giveBack(key, holder);
                }
            } else if (!mine && running != null) {
                end(key, holder);
            }
            rest();
        }
    }

    private void rest() {
        try {
            var ignored = changed.tryAcquire(people.times.claimEvery().toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException never) {
            log.warn("The watch over your own code was interrupted"); // nothing interrupts this thread
        }
    }

    private void begin() {
        var run = new Run();
        running = run;
        run.start();
    }

    /** The claim stays until your own code has stopped. Otherwise two processes could do the same. */
    private void end(String key, String holder) {
        var run = running;
        run.stop();
        while (!stoppedIn(run)) {
            String slow;
            try {
                slow = people.vault.claim(key, holder, people.times.claimLasts()) ? null : "it has the claim";
            } catch (StoreFailed failed) {
                slow = failed.getMessage();
            }
            if (slow != null) {
                log.error("Your own code is slow to stop, and may run in another process by now: {}", slow);
            }
        }
        running = null;
        member.ownCodeEnded();
        people.vault.giveBack(key, holder);
    }

    private boolean stoppedIn(Run run) {
        try {
            return run.thread.join(people.times.claimEvery());
        } catch (InterruptedException never) {
            return false;
        }
    }
}
