# traderspost-java-relay

**A Java package for the server of a trading app on [TradersPost](https://traderspost.io).** It stands between your app and TradersPost. To the app it looks like TradersPost, so the app uses a
[TradersPost SDK](https://docs.traderspost.io) as always, with your address as its base URL. Your server holds the tokens and the live connections, decides
which calls the app may make, and runs your own code. You do not need it for an app that talks to TradersPost by itself.

You need Java 21 or newer. The package is not on Maven Central yet, so say in your `pom.xml` where it is:

```xml
<repositories>
    <!-- First, so that everything else is taken from there. -->
    <repository>
        <id>central</id>
        <url>https://repo.maven.apache.org/maven2</url>
    </repository>
    <repository>
        <id>traderspost-relay</id>
        <url>https://raw.githubusercontent.com/TradersPost/traderspost-java-relay/maven/</url>
    </repository>
</repositories>

<dependencies>
    <dependency>
        <groupId>io.traderspost</groupId>
        <artifactId>traderspost-relay</artifactId>
        <version>0.1.0</version>
    </dependency>
</dependencies>
```

[`Server.java`](example/src/main/java/example/Server.java) in `example` is a whole server.

**To start an app, copy the template** [traderspost-java-server](https://github.com/TradersPost/traderspost-java-server): `tp new my-app --server java` of the
[TradersPost command line](https://github.com/TradersPost/traderspost-cli) does that. It uses this package, and adds a client, PostgreSQL and tests.

**The public API is not open to everyone yet.** The [documentation](https://docs.traderspost.io) has the news.

- **It can sleep.** It connects to TradersPost when a device connects, and disconnects half a minute after the last one left. Then it holds nothing open, and
  the next device wakes it. With `alwaysOn` your own code runs for everybody who is signed in, with no device connected and again after a restart. That needs
  a host that never sleeps.
- **You decide where sign-ins are kept.** Without a `store` they are in memory and end with the process. Write the five functions of
  [`Store`](src/main/java/io/traderspost/relay/Store.java) for your database, and give a secret of 32 characters or more with it: what the store gets is encrypted with it.
- **More than one process can run,** behind any load balancer, with the same store and secret. One of them renews a token at a time, and your own code runs for a
  person in one of them. When that process dies, another goes on with it within two minutes.
- **`before` sees every change before it is sent,** and can change it or refuse it. `after` gets the answer. A call is never sent twice.
- **`happened` can hear a thing twice, and miss one.** After an interruption there is a new snapshot: compare it with what you knew, and look at the open orders
  before you send one.
- The devices of a person share one connection for each kind of data in a process, and with it the
  [limits of a connection](https://docs.traderspost.io/docs/developer-resources/public-api-streaming).

Everybody trades only in accounts of their own: never use the sign-in of one person for another.

## Your own code may wait

Everything runs in virtual threads, which is why it needs Java 21 and not the 11 of the SDK. Each call and each person has one of its own, so your code can ask a database or
another server and hold up nobody. Two things to know:

- **When your code must stop for a person, its thread is interrupted,** as another process may go on with it. Do not swallow an `InterruptedException`.
- **The HTTP client of Java repeats a `GET` by itself** when a connection turns out to be closed. This package turns that off with the system property
  `jdk.httpclient.redirects.retrylimit`, which counts for the whole process. Set the property yourself when your program uses that client before it makes the relay.

Each connection is an open file, and the system allows a process only so many (`ulimit -n`). Devices get three quarters of them, and the next ones wait. With `alwaysOn` there
is a connection to TradersPost and a thread of the SDK for each person and kind of data: reckon with 1 MB for each.

`listen` starts a web server, and `close` stops it once your own code has stopped. To use it next to Spring or another framework, let it listen on a port of its own.

## Libraries

| Library | Why |
| ------- | --- |
| [TradersPost Java SDK](https://github.com/TradersPost/traderspost-java-sdk) | The sign-in, the calls of your code and the live data |
| [Jetty](https://jetty.org) | The web server. The one in Java has no WebSockets |
| [Jackson](https://github.com/FasterXML/jackson) | JSON. The SDK brings it already |
| [SLF4J](https://www.slf4j.org) | What goes wrong is logged with it. Jetty brings it already |

## Work on it

```bash
mvn verify
```

The tests need no account and no network: they start a pretend TradersPost on this computer. `mvn spotless:apply` formats the code.

| File in `src/main/java/io/traderspost/relay` | What is in it |
| ---- | ------------- |
| `Relay`, `Allow`, `Person`, `Change`, `Request`, `Answer`, `Refused` | What you call |
| `Store`, `MemoryStore`, `Vault`, `Secret` | What is kept, and its encryption |
| `SignIns`, `Sessions`, `Session` | The sign-in, and the renewal of tokens |
| `Calls`, `Api`, `WebServer` | The calls |
| `People`, `Member`, `Line`, `Tap` | The live data, shared by the devices of a person |
| `Devices`, `Device` | The connections of the devices |
| `OwnCode` | Runs your own code, in one process at a time |

## License

[Apache 2.0](LICENSE)
