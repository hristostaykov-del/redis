# Test PUBLISH propagation across the cluster.

start_cluster 5 5 {tags {external:skip cluster}} {

proc test_cluster_publish {instance instances} {
    # Subscribe all the instances but the one we use to send.
    for {set j 0} {$j < $instances} {incr j} {
        if {$j != $instance} {
            R $j deferred 1
            R $j subscribe testchannel
            R $j read; # Read the subscribe reply
        }
    }

    set data [randomValue]
    R $instance PUBLISH testchannel $data

    # Read the message back from all the nodes.
    for {set j 0} {$j < $instances} {incr j} {
        if {$j != $instance} {
            set msg [R $j read]
            assert {$data eq [lindex $msg 2]}
            R $j unsubscribe testchannel
            R $j read; # Read the unsubscribe reply
            R $j deferred 0
        }
    }
}

test "Test publishing to master" {
    test_cluster_publish 0 10
}

test "Test publishing to slave" {
    test_cluster_publish 5 10
}

test "Pub/Sub counters: every node counts the message, one node its delivery" {
    for {set j 0} {$j < 10} {incr j} {
        R $j config resetstat
    }
    set rd [redis_deferring_client -3]
    subscribe $rd {testchannel}

    assert_equal 0 [R 0 publish testchannel hello]
    assert_equal {message testchannel hello} [$rd read]

    # Node 0 counts the message it published. Every other node gets it over
    # the cluster bus and counts it too, although only node 3 has a subscriber.
    # Node 3 also counts its delivery, "*3 $7 message $11 testchannel $5
    # hello": 4 + 13 + 18 + 11 bytes.
    for {set j 0} {$j < 10} {incr j} {
        set expected {pubsub_published_messages 1 pubsub_published_bytes 5}
        if {$j == 3} {
            lappend expected pubsub_delivered_messages 1 pubsub_delivered_bytes 46
        }
        wait_for_condition 50 100 {
            [pubsub_traffic [list R $j]] eq $expected
        } else {
            fail "node $j counted: [pubsub_traffic [list R $j]]"
        }
    }

    $rd close
}

test "PUBSUB HOTCHANNELS: a node lists the channel of a message that it drops" {
    # Node 1 has no subscriber, so it drops the messages that reach it over
    # the cluster bus.
    assert_equal {0 0} [list [s -1 pubsub_channels] [s -1 pubsub_patterns]]
    R 1 pubsub hotchannels start metrics 3 published-messages delivered-messages delivered-bytes
    R 0 publish hotchannel hello
    R 0 publish hotchannel hello
    wait_for_condition 50 100 {
        [lsearch -exact [hotchannels_list published-messages channels {R 1}] {hotchannel 2 0}] != -1
    } else {
        fail "node 1 listed: [hotchannels_list published-messages channels {R 1}]"
    }
    assert_equal {} [hotchannels_list delivered-messages channels {R 1}]
    assert_equal {} [hotchannels_list delivered-bytes channels {R 1}]
    assert_equal OK [R 1 pubsub hotchannels stop]
    assert_equal OK [R 1 pubsub hotchannels reset]
}

} ;# start_cluster
