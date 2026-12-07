# Tests of PUBSUB HOTCHANNELS, the tracking of the channels with the most
# traffic.

start_server {tags {"pubsub external:skip"}} {
    # Start a session with the given metrics and options. A session that a
    # failed test left running is stopped first.
    proc hotchannels_start {metrics args} {
        r pubsub hotchannels stop
        r pubsub hotchannels start metrics [llength $metrics] {*}$metrics {*}$args
    }

    set all_metrics {published-messages delivered-messages delivered-bytes}

    # Open 'count' clients that are subscribed to 'channel'.
    proc hotchannels_subscribers {channel count} {
        set clients {}
        for {set j 0} {$j < $count} {incr j} {
            set rd [redis_deferring_client]
            subscribe $rd [list $channel]
            lappend clients $rd
        }
        return $clients
    }

    test {PUBSUB HOTCHANNELS: the replies with no session} {
        assert_equal {} [r pubsub hotchannels get]
        assert_equal {} [r pubsub hotchannels stop]
        assert_equal OK [r pubsub hotchannels reset]
    }

    test {PUBSUB HOTCHANNELS: the rules of a session} {
        assert_equal OK [r pubsub hotchannels start metrics 1 published-messages]
        assert_error "*already in progress*" {r pubsub hotchannels start metrics 1 published-messages}
        assert_error "*stop tracking first*" {r pubsub hotchannels reset}
        r publish news hello
        assert_equal 1 [dict get [hotchannels_get] tracking-active]
        assert_equal {{news 1 0}} [hotchannels_list published-messages]

        # A session that has stopped keeps its result and tracks nothing more.
        assert_equal OK [r pubsub hotchannels stop]
        assert_equal {} [r pubsub hotchannels stop]
        r publish news hello
        assert_equal 0 [dict get [hotchannels_get] tracking-active]
        assert_equal {{news 1 0}} [hotchannels_list published-messages]

        # START replaces a session that has stopped.
        assert_equal OK [r pubsub hotchannels start metrics 1 published-messages]
        assert_equal {} [hotchannels_list published-messages]
        assert_equal OK [r pubsub hotchannels stop]
        assert_equal OK [r pubsub hotchannels reset]
        assert_equal {} [r pubsub hotchannels get]
    }

    test {PUBSUB HOTCHANNELS: the errors of the command} {
        foreach {options error} {
            {}                                           "*METRICS parameter is required*"
            {count 5}                                    "*METRICS parameter is required*"
            {metrics 0 delivered-bytes}                  "*METRICS count must be between 1 and 3*"
            {metrics 4 delivered-bytes}                  "*METRICS count must be between 1 and 3*"
            {metrics 2 delivered-bytes}                  "*METRICS count does not match*"
            {metrics 1 bytes}                            "*METRICS must be PUBLISHED-MESSAGES*"
            {metrics 2 delivered-bytes count 5}          "*METRICS must be PUBLISHED-MESSAGES*"
            {metrics 2 delivered-bytes delivered-bytes}  "*METRICS DELIVERED-BYTES defined more than once*"
            {metrics 1 delivered-bytes count 0}          "*COUNT must be between 1 and 64*"
            {metrics 1 delivered-bytes count 65}         "*COUNT must be between 1 and 64*"
            {metrics 1 delivered-bytes duration -1}      "*DURATION must be between 0 and 1000000*"
            {metrics 1 delivered-bytes sample 0}         "*SAMPLE ratio must be positive*"
            {metrics 1 delivered-bytes count}            "*syntax error*"
            {metrics 1 delivered-bytes slots 1 0}        "*syntax error*"
        } {
            assert_error $error {r pubsub hotchannels start {*}$options}
        }
        assert_equal {} [r pubsub hotchannels get]

        assert_error "*syntax error*" {r pubsub hotchannels get now}
        assert_error "*syntax error*" {r pubsub hotchannels pause}
        assert_error "*wrong number of arguments*" {r pubsub hotchannels}
    }

    test {PUBSUB HOTCHANNELS: the fields of the reply follow the options} {
        hotchannels_start delivered-bytes
        set reply [hotchannels_get]
        assert_equal {tracking-active sample-ratio collection-start-time-unix-ms collection-duration-ms channels shard-channels} [dict keys $reply]
        assert_equal 1 [dict get $reply sample-ratio]
        foreach kind {channels shard-channels} {
            assert_equal {published-messages 0 delivered-messages 0 delivered-bytes 0 by-delivered-bytes {}} [dict get $reply $kind]
        }
        r pubsub hotchannels stop

        # With sampling there are also the totals of the sampled messages.
        hotchannels_start $all_metrics sample 3
        set reply [hotchannels_get]
        assert_equal 3 [dict get $reply sample-ratio]
        foreach kind {channels shard-channels} {
            assert_equal {published-messages 0 delivered-messages 0 delivered-bytes 0 sampled-published-messages 0 sampled-delivered-messages 0 sampled-delivered-bytes 0 by-published-messages {} by-delivered-messages {} by-delivered-bytes {}} [dict get $reply $kind]
        }
        r pubsub hotchannels stop
    }

    test {PUBSUB HOTCHANNELS: a channel with no subscriber is listed by its messages only} {
        hotchannels_start $all_metrics count 2
        foreach {channel messages} {a 3 b 5 c 1} {
            for {set j 0} {$j < $messages} {incr j} {
                r publish $channel hello
            }
        }

        # COUNT 2 leaves the third channel out.
        assert_equal {{b 5 0} {a 3 0}} [hotchannels_list published-messages]
        assert_equal {} [hotchannels_list delivered-messages]
        assert_equal {} [hotchannels_list delivered-bytes]
        assert_equal 9 [dict get [hotchannels_get] channels published-messages]
        r pubsub hotchannels stop
    }

    test {PUBSUB HOTCHANNELS: each metric gives its own order} {
        set clients [concat \
            [hotchannels_subscribers chatty 1] \
            [hotchannels_subscribers quiet 4] \
            [hotchannels_subscribers big 1]]
        r config resetstat
        hotchannels_start $all_metrics
        for {set j 0} {$j < 10} {incr j} {
            r publish chatty hello
        }
        for {set j 0} {$j < 3} {incr j} {
            r publish quiet hello
        }
        r publish big [string repeat x 1000]

        # A delivery is 40 bytes on chatty, 39 on quiet and 1035 on big.
        assert_equal {{chatty 10 1} {quiet 3 4} {big 1 1}} [hotchannels_list published-messages]
        assert_equal {{quiet 12 4} {chatty 10 1} {big 1 1}} [hotchannels_list delivered-messages]
        assert_equal {{big 1035 1} {quiet 468 4} {chatty 400 1}} [hotchannels_list delivered-bytes]

        # The totals of the session are those of INFO for the same messages.
        set totals [dict get [hotchannels_get] channels]
        assert_equal [s pubsub_published_messages] [dict get $totals published-messages]
        assert_equal [s pubsub_delivered_messages] [dict get $totals delivered-messages]
        assert_equal [s pubsub_delivered_bytes] [dict get $totals delivered-bytes]

        r pubsub hotchannels stop
        foreach rd $clients {
            $rd close
        }
    }

    test {PUBSUB HOTCHANNELS: a row has the current subscriber count} {
        lassign [hotchannels_subscribers news 2] rd1 rd2
        hotchannels_start delivered-messages
        r publish news hello
        assert_equal {{news 2 2}} [hotchannels_list delivered-messages]
        r pubsub hotchannels stop

        # The count follows the subscribers, also after the session stopped.
        $rd1 close
        wait_for_condition 50 100 {
            [hotchannels_list delivered-messages] eq {{news 2 1}}
        } else {
            fail "The row is [hotchannels_list delivered-messages]"
        }
        $rd2 close
        wait_for_condition 50 100 {
            [hotchannels_list delivered-messages] eq {{news 2 0}}
        } else {
            fail "The row is [hotchannels_list delivered-messages]"
        }
    }

    test {PUBSUB HOTCHANNELS: a delivery through a pattern counts for the channel} {
        set rd [redis_deferring_client]
        psubscribe $rd {news.*}
        hotchannels_start $all_metrics
        r publish news.sport hello
        r publish news.sport hello

        # The channel itself has no subscriber. A delivery through the pattern
        # is 58 bytes.
        assert_equal {{news.sport 2 0}} [hotchannels_list published-messages]
        assert_equal {{news.sport 2 0}} [hotchannels_list delivered-messages]
        assert_equal {{news.sport 116 0}} [hotchannels_list delivered-bytes]
        r pubsub hotchannels stop
        $rd close
    }

    test {PUBSUB HOTCHANNELS: sharded channels have their own lists} {
        set rd [redis_deferring_client]
        ssubscribe $rd {orders}
        hotchannels_start $all_metrics
        r spublish orders hello
        r publish orders hello

        # The sharded channel has a subscriber and the regular channel of the
        # same name has none. The delivery is 41 bytes.
        set reply [hotchannels_get]
        assert_equal {published-messages 1 delivered-messages 1 delivered-bytes 41 by-published-messages {{orders 1 1}} by-delivered-messages {{orders 1 1}} by-delivered-bytes {{orders 41 1}}} [dict get $reply shard-channels]
        assert_equal {published-messages 1 delivered-messages 0 delivered-bytes 0 by-published-messages {{orders 1 0}} by-delivered-messages {} by-delivered-bytes {}} [dict get $reply channels]
        r pubsub hotchannels stop
        $rd close
    }

    test {PUBSUB HOTCHANNELS: keyspace notifications are not tracked} {
        r config set notify-keyspace-events KEA
        set rd [redis_deferring_client]
        psubscribe $rd {__key*}
        r config resetstat
        hotchannels_start $all_metrics
        r set foo bar
        assert_morethan [s pubsub_keyspace_notifications_delivered_messages] 0
        assert_equal {published-messages 0 delivered-messages 0 delivered-bytes 0 by-published-messages {} by-delivered-messages {} by-delivered-bytes {}} [dict get [hotchannels_get] channels]
        r pubsub hotchannels stop
        r config set notify-keyspace-events ""
        $rd close
    }

    test {PUBSUB HOTCHANNELS: SAMPLE tracks a part of the messages} {
        set rd [redis_deferring_client]
        subscribe $rd {news}
        hotchannels_start $all_metrics sample 2
        r eval {for i = 1, 1000 do redis.call('publish', 'news', 'hello') end} 0

        # The totals of all the messages do not depend on the sampling. A
        # delivery is 38 bytes.
        set totals [dict get [hotchannels_get] channels]
        assert_equal 1000 [dict get $totals published-messages]
        assert_equal 1000 [dict get $totals delivered-messages]
        assert_equal 38000 [dict get $totals delivered-bytes]

        # About a half of the messages is sampled, and the lists hold only
        # those.
        set sampled [dict get $totals sampled-published-messages]
        assert_range $sampled 300 700
        assert_equal $sampled [dict get $totals sampled-delivered-messages]
        assert_equal [expr {$sampled * 38}] [dict get $totals sampled-delivered-bytes]
        assert_equal [list [list news $sampled 1]] [dict get $totals by-published-messages]
        assert_equal [list [list news $sampled 1]] [dict get $totals by-delivered-messages]
        assert_equal [list [list news [expr {$sampled * 38}] 1]] [dict get $totals by-delivered-bytes]
        r pubsub hotchannels stop
        $rd close
    }

    test {PUBSUB HOTCHANNELS: DURATION stops the session} {
        hotchannels_start published-messages duration 1
        r publish news hello
        wait_for_condition 50 100 {
            [dict get [hotchannels_get] tracking-active] == 0
        } else {
            fail "The session did not stop"
        }
        assert_morethan_equal [dict get [hotchannels_get] collection-duration-ms] 1000
        r publish news hello
        assert_equal {{news 1 0}} [hotchannels_list published-messages]
    }

    test {PUBSUB HOTCHANNELS: the reply is the same in RESP3} {
        hotchannels_start $all_metrics
        r publish news hello
        r pubsub hotchannels stop
        set resp2 [hotchannels_get]
        r hello 3
        set resp3 [hotchannels_get]
        r hello 2
        assert_equal $resp2 $resp3
        assert_equal OK [r pubsub hotchannels reset]
    }

    test {PUBSUB HOTCHANNELS: the memory of a session is in the overhead total} {
        # Start from no session, whatever the earlier tests left.
        r pubsub hotchannels stop
        r pubsub hotchannels reset
        set before [dict get [r memory stats] overhead.total]

        # The session has six lists of about 90 KB each.
        hotchannels_start $all_metrics
        assert_morethan [expr {[dict get [r memory stats] overhead.total] - $before}] 500000
        r pubsub hotchannels stop
        r pubsub hotchannels reset
        assert_lessthan [expr {abs([dict get [r memory stats] overhead.total] - $before)}] 100000
    }

    test {PUBSUB HOTCHANNELS: it is an admin command} {
        r acl setuser hotuser on nopass +@pubsub
        set c [redis_client]
        $c auth hotuser pass
        assert_equal 0 [$c pubsub numpat]
        assert_error "NOPERM*" {$c pubsub hotchannels get}

        # The container command grants every subcommand.
        r acl setuser hotuser +pubsub
        assert_equal {} [$c pubsub hotchannels get]
        $c close
        r acl deluser hotuser

        assert_error "*not allowed from script*" {
            r eval {return redis.call('pubsub', 'hotchannels', 'get')} 0
        }
    }
}
