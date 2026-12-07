# Test PUBSUB shard propagation in a cluster slot.

start_cluster 3 3 {tags {external:skip cluster}} {

set cluster [redis_cluster 127.0.0.1:[srv 0 port]]

test "Pub/Sub shard basics" {
    set slot [$cluster cluster keyslot "channel.0"]
    array set publishnode [$cluster masternode_for_slot $slot]
    array set notshardnode [$cluster masternode_notfor_slot $slot]

    set publishclient [redis_client_by_addr $publishnode(host) $publishnode(port)]
    set subscribeclient [redis_deferring_client_by_addr $publishnode(host) $publishnode(port)]
    set subscribeclient2 [redis_deferring_client_by_addr $publishnode(host) $publishnode(port)]
    set anotherclient [redis_deferring_client_by_addr $notshardnode(host) $notshardnode(port)]

    $subscribeclient ssubscribe channel.0
    $subscribeclient read

    $subscribeclient2 ssubscribe channel.0
    $subscribeclient2 read

    $anotherclient ssubscribe channel.0
    catch {$anotherclient read} err
    assert_match {MOVED *} $err

    set data [randomValue]
    $publishclient spublish channel.0 $data

    set msg [$subscribeclient read]
    assert_equal $data [lindex $msg 2]

    set msg [$subscribeclient2 read]
    assert_equal $data [lindex $msg 2]

    $publishclient close
    $subscribeclient close
    $subscribeclient2 close
    $anotherclient close
}

test "client can't subscribe to multiple shard channels across different slots in same call" {
    catch {$cluster ssubscribe channel.0 channel.1} err
    assert_match {CROSSSLOT Keys*} $err
}

test "client can subscribe to multiple shard channels across different slots in separate call" {
    $cluster ssubscribe ch3
    $cluster ssubscribe ch7

    $cluster sunsubscribe ch3
    $cluster sunsubscribe ch7
}

test "sunsubscribe without specifying any channel would unsubscribe all shard channels subscribed" {
    set publishclient [redis_client_by_addr $publishnode(host) $publishnode(port)]
    set subscribeclient [redis_deferring_client_by_addr $publishnode(host) $publishnode(port)]

    set sub_res [ssubscribe $subscribeclient [list "\{channel.0\}1" "\{channel.0\}2" "\{channel.0\}3"]]
    assert_equal [list 1 2 3] $sub_res
    sunsubscribe $subscribeclient

    assert_equal 0 [$publishclient spublish "\{channel.0\}1" hello]
    assert_equal 0 [$publishclient spublish "\{channel.0\}2" hello]
    assert_equal 0 [$publishclient spublish "\{channel.0\}3" hello]

    $publishclient close
    $subscribeclient close
}

test "Verify Pub/Sub and Pub/Sub shard no overlap" {
    set slot [$cluster cluster keyslot "channel.0"]
    array set publishnode [$cluster masternode_for_slot $slot]
    array set notshardnode [$cluster masternode_notfor_slot $slot]

    set publishshardclient [redis_client_by_addr $publishnode(host) $publishnode(port)]
    set publishclient [redis_deferring_client_by_addr $publishnode(host) $publishnode(port)]
    set subscribeshardclient [redis_deferring_client_by_addr $publishnode(host) $publishnode(port)]
    set subscribeclient [redis_deferring_client_by_addr $publishnode(host) $publishnode(port)]

    $subscribeshardclient deferred 1
    $subscribeshardclient ssubscribe channel.0
    $subscribeshardclient read

    $subscribeclient deferred 1
    $subscribeclient subscribe channel.0
    $subscribeclient read

    set sharddata "testingpubsubdata"
    $publishshardclient spublish channel.0 $sharddata

    set data "somemoredata"
    $publishclient publish channel.0 $data

    set msg [$subscribeshardclient read]
    assert_equal $sharddata [lindex $msg 2]

    set msg [$subscribeclient read]
    assert_equal $data [lindex $msg 2]

    $publishshardclient close
    $publishclient close
    $subscribeclient close
    $subscribeshardclient close
}

test "PUBSUB channels/shardchannels" {
    set subscribeclient [redis_deferring_client_by_addr $publishnode(host) $publishnode(port)]
    set subscribeclient2 [redis_deferring_client_by_addr $publishnode(host) $publishnode(port)]
    set subscribeclient3 [redis_deferring_client_by_addr $publishnode(host) $publishnode(port)]
    set publishclient [redis_client_by_addr  $publishnode(host) $publishnode(port)]

    ssubscribe $subscribeclient [list "\{channel.0\}1"]
    ssubscribe $subscribeclient2 [list "\{channel.0\}2"]
    ssubscribe $subscribeclient3 [list "\{channel.0\}3"]
    assert_equal {3} [llength [$publishclient pubsub shardchannels]]

    subscribe $subscribeclient [list "\{channel.0\}4"]
    assert_equal {3} [llength [$publishclient pubsub shardchannels]]

    sunsubscribe $subscribeclient
    $subscribeclient read
    set channel_list [$publishclient pubsub shardchannels]
    assert_equal {2} [llength $channel_list]
    assert {[lsearch -exact $channel_list "\{channel.0\}2"] >= 0}
    assert {[lsearch -exact $channel_list "\{channel.0\}3"] >= 0}

    $publishclient close
    $subscribeclient close
    $subscribeclient2 close
    $subscribeclient3 close
}

test "Pub/Sub counters: a sharded message in its shard and in the other shards" {
    set publishclient [redis_client_by_addr $publishnode(host) $publishnode(port)]
    set subscribeclient [redis_deferring_client_by_addr $publishnode(host) $publishnode(port)]
    set masterid [$publishclient cluster myid]
    set shardid [$publishclient cluster myshardid]
    for {set j 0} {$j < 6} {incr j} {
        if {[R $j cluster myshardid] eq $shardid && [R $j cluster myid] ne $masterid} {
            set replica $j
        }
    }
    set replicaclient [redis_deferring_client_by_addr [srv -$replica host] [srv -$replica port]]
    set syncclient [redis_deferring_client_by_addr [srv -$replica host] [srv -$replica port]]

    # Messages reach the replica over the cluster bus, in order and with some
    # delay. A regular message read on the replica shows that the replica has
    # handled every message that its master published before it.
    subscribe $syncclient {sync}
    $publishclient publish sync 1
    assert_equal {message sync 1} [$syncclient read]
    for {set j 0} {$j < 6} {incr j} {
        R $j config resetstat
    }

    # The replica has no shard subscriber when the first message arrives, and
    # it has one when the second does.
    ssubscribe $subscribeclient {channel.0}
    assert_equal 1 [$publishclient spublish channel.0 hello]
    $publishclient publish sync 2
    assert_equal {message sync 2} [$syncclient read]
    ssubscribe $replicaclient {channel.0}
    assert_equal 1 [$publishclient spublish channel.0 hello]
    assert_equal {smessage channel.0 hello} [$replicaclient read]

    # The master counts both messages and their deliveries. The replica counts
    # both messages too, although it drops the first one for lack of a shard
    # subscriber, and one delivery. The other shards do not get the messages.
    # A delivery is "*3 $8 smessage $9 channel.0 $5 hello": 4 + 14 + 15 + 11
    # bytes.
    for {set j 0} {$j < 6} {incr j} {
        set expected {}
        if {[R $j cluster myid] eq $masterid} {
            set expected [list \
                pubsubshard_published_messages 2 pubsubshard_published_bytes 10 \
                pubsubshard_delivered_messages 2 pubsubshard_delivered_bytes 88]
        } elseif {$j == $replica} {
            set expected [list \
                pubsubshard_published_messages 2 pubsubshard_published_bytes 10 \
                pubsubshard_delivered_messages 1 pubsubshard_delivered_bytes 44]
        }
        assert_equal $expected [dict filter [pubsub_traffic [list R $j]] key pubsubshard*]
    }

    $publishclient close
    $subscribeclient close
    $replicaclient close
    $syncclient close
}

test "PUBSUB HOTCHANNELS: a replica lists the channel of a sharded message that it drops" {
    set publishclient [redis_client_by_addr $publishnode(host) $publishnode(port)]
    set masterid [$publishclient cluster myid]
    set shardid [$publishclient cluster myshardid]
    for {set j 0} {$j < 6} {incr j} {
        if {[R $j cluster myshardid] eq $shardid && [R $j cluster myid] ne $masterid} {
            set replica $j
        }
    }

    # The replica has no shard subscriber, so it drops the message that its
    # master sends over the cluster bus.
    wait_for_condition 50 100 {
        [s -$replica pubsubshard_channels] == 0
    } else {
        fail "The replica still has a shard subscriber"
    }
    R $replica pubsub hotchannels start metrics 3 published-messages delivered-messages delivered-bytes
    $publishclient spublish channel.0 hello
    wait_for_condition 50 100 {
        [hotchannels_list published-messages shard-channels [list R $replica]] eq {{channel.0 1 0}}
    } else {
        fail "The replica listed: [hotchannels_list published-messages shard-channels [list R $replica]]"
    }
    assert_equal {} [hotchannels_list delivered-messages shard-channels [list R $replica]]
    assert_equal {} [hotchannels_list delivered-bytes shard-channels [list R $replica]]
    assert_equal OK [R $replica pubsub hotchannels stop]
    assert_equal OK [R $replica pubsub hotchannels reset]

    $publishclient close
}

$cluster close

} ;# start_cluster
