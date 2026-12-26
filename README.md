# kafka

A client for Apache Kafka, for Foundation programs. It speaks to the brokers itself, without librdkafka. It needs brokers of
version 2.1 or later; it was tried with 4.4.

- `Open` makes a client from a `Config`, which `At` starts with the address of one broker. TLS, names and passwords (SCRAM,
  PLAIN, tokens) and a `Packing` (gzip, Snappy, LZ4, Zstandard) are set there.
- `Send` and `SendAll` send records. Records of all tasks go out together, and wait until every broker that keeps them has
  them. After a lost connection they are sent again, for about half a minute, and are still kept only once.
- Records with the same key go to the same partition, the one that the Java client would choose.
- `Fetch` reads a partition from an offset on, and `Offset` finds the oldest, the newest, or the one of a time.
- `Join` reads topics together with the other members of a group, also with those written in other languages. `Events` gives
  the records, and `Member.Commit` says that the work on them is done.
- `Topics`, `CreateTopic`, `CreateTopicWith` and `DeleteTopic` look after topics.
- `Reason` puts an `Error` in words, and `Code` gives the number that Kafka has for it.

A group gives each record at least once: what was not committed when a member went away comes again to another one. Records of
transactions that were given up are never seen. The client cannot start transactions itself, and knows neither the schema
registry nor the groups of KIP-848.

## Use

```
dependency kafka ^0.1.0 registry foundation
```

```foundation
import kafka

task greet($handle kafka.Handle) void {
    const sending = handle.Send(kafka.Text("greetings", "anna", "hello"))
    const sent = $sending.wait()
    match sent {
        Ok(place): print("sent")
        Err(error): print(kafka.Reason(error))
    }
}

task listen() void {
    const rules = kafka.GroupFor("readers", "greetings")
    const group = kafka.Join(kafka.At("localhost:9092"), $rules)
    const kafka.Group { Events Member Running } = group
    while true {
        const received = Events.receive()
        const event = received else {
            return
        }
        match event {
            Records(batch): {
                batch.Records.Each(fn(at usize, one kafka.Record) void {
                    const words = one.Text() else {
                        return
                    }
                    print(words)
                })
                const committing = Member.Commit(batch)
                const committed = $committing.wait()
                committed else error {
                    print(kafka.Reason(error))
                    return
                }
            }
            Trouble(error): print(kafka.Reason(error))
        }
    }
}

fn main() i32 {
    const client = kafka.Open(kafka.At("localhost:9092"))
    const greeting = spawn greet(client.Handle.Clone())
    $greeting.wait()
    const closing = $client.Close()
    $closing.wait()
    const listening = spawn listen()
    $listening.wait()
    0
}
```

The hashes in the tests are those in the tests of Kafka. The tests need no broker.

## License

MIT OR Apache-2.0.
