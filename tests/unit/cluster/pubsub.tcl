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

test "Pub/Sub counters: a message that arrives from another node" {
    for {set j 0} {$j < 10} {incr j} {
        R $j config resetstat
    }
    set rd3 [redis_deferring_client -3]
    set rd4 [redis_deferring_client -4]
    subscribe $rd3 {testchannel}
    subscribe $rd4 {otherchannel}

    assert_equal 0 [R 0 publish testchannel hello]
    assert_equal {message testchannel hello} [$rd3 read]

    # Node 0 counts the message it published. A node that gets it over the
    # cluster bus counts it only if it has a subscriber, of any channel: with
    # none it drops the message at once. Node 3 also counts its delivery,
    # "*3 $7 message $11 testchannel $5 hello": 4 + 13 + 18 + 11 bytes.
    for {set j 0} {$j < 10} {incr j} {
        set expected {}
        if {$j == 0 || $j == 3 || $j == 4} {
            set expected {pubsub_published_messages 1 pubsub_published_bytes 5}
        }
        if {$j == 3} {
            lappend expected pubsub_delivered_messages 1 pubsub_delivered_bytes 46
        }
        wait_for_condition 50 100 {
            [pubsub_traffic [list R $j]] eq $expected
        } else {
            fail "node $j counted: [pubsub_traffic [list R $j]]"
        }
    }

    $rd3 close
    $rd4 close
}

} ;# start_cluster
