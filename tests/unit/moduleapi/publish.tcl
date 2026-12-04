set testmodule [file normalize tests/modules/publish.so]

start_server {tags {"modules external:skip"}} {
    r module load $testmodule

    test {PUBLISH and SPUBLISH via a module} {
        set rd1 [redis_deferring_client]
        set rd2 [redis_deferring_client]

        assert_equal {1} [ssubscribe $rd1 {chan1}]
        assert_equal {1} [subscribe $rd2 {chan1}]
        assert_equal 1 [r publish.shard chan1 hello]
        assert_equal 1 [r publish.classic chan1 world]
        assert_equal {smessage chan1 hello} [$rd1 read]
        assert_equal {message chan1 world} [$rd2 read]
        $rd1 close
        $rd2 close
    }

    test {Pub/Sub counters: a message published by a module is counted} {
        pubsub_traffic_reset
        set rd1 [redis_deferring_client]
        set rd2 [redis_deferring_client]
        ssubscribe $rd1 {chan1}
        subscribe $rd2 {chan1}

        # "*3 $7 message $5 chan1 $5 world" is 4 + 13 + 11 + 11 bytes, and
        # "smessage" makes the sharded one a byte longer.
        assert_equal 1 [r publish.shard chan1 hello]
        assert_equal 1 [r publish.classic chan1 world]
        assert_equal [list \
            pubsub_published_messages 1 pubsub_published_bytes 5 \
            pubsub_delivered_messages 1 pubsub_delivered_bytes 39 \
            pubsubshard_published_messages 1 pubsubshard_published_bytes 5 \
            pubsubshard_delivered_messages 1 pubsubshard_delivered_bytes 40 \
        ] [pubsub_traffic]

        $rd1 close
        $rd2 close
    }

    test {module publish to self with multi message} {
        r hello 3
        r subscribe foo

        # published message comes after the response of the command that issued it.
        assert_equal [r publish.classic_multi foo bar vaz] {1 1}
        assert_equal [r read] {message foo bar}
        assert_equal [r read] {message foo vaz}

        r unsubscribe foo
        r hello 2
        set _ ""
    } {} {resp3}

}
