# Rules for working on this package

For AI coding agents and for people. To build an app, use the template [traderspost-java-server](https://github.com/TradersPost/traderspost-java-server) instead. It does
the same as [traderspost-go-relay](https://github.com/TradersPost/traderspost-go-relay): a change of what it does belongs in both.

`mvn verify` has to pass before a change is done. `mvn spotless:apply` formats the code. The README says what is in which file.

1. **A token or ticket of TradersPost never leaves the server.** Not in an answer, a log or an error, and into the store only encrypted.
2. **A call is sent once.** `CallsTest` has a test that the HTTP client does not repeat one by itself. Keep it.
3. **One renewal of a token at a time,** in all processes together. A refresh token works once.
4. **An outage signs nobody out.** Neither TradersPost nor the store may be down and cost somebody their sign-in.
5. **Your own code runs for a person in one process at a time.** The claim is given back only when the code has stopped.
6. **No lock is held while something waits.** Locks are taken in this order: `People`, `Member`, `Line`, and then those of the SDK. Where a thread has to wait with a lock, it is a
   `ReentrantLock`: in Java 21 a `synchronized` block that waits holds a thread of the system.
7. **One slow device holds up nobody.** What is written to a device goes into its own queue.
8. **The app is told when data is old.** When the connection to TradersPost is lost, the devices are disconnected.
9. **Nothing of Jetty is in what people call.** Only `WebServer`, `Device` and `internal` know it.
10. A change of what it does comes with a test, and the tests use no account and no network.
