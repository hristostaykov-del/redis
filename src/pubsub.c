/*
 * Copyright (c) 2009-Present, Redis Ltd.
 * All rights reserved.
 *
 * Copyright (c) 2024-present, Valkey contributors.
 * All rights reserved.
 *
 * Licensed under your choice of (a) the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 *
 * Portions of this file are available under BSD3 terms; see REDISCONTRIBUTIONS for more information.
 */

#include "server.h"
#include "cluster.h"
#include "cluster_slot_stats.h"
#include "chk.h"

/* Structure to hold the pubsub related metadata. Currently used
 * for pubsub and pubsubshard feature. */
typedef struct pubsubtype {
    int shard;
    dict *(*clientPubSubChannels)(client*);
    int (*subscriptionCount)(client*);
    kvstore **serverPubSubChannels;
    robj **subscribeMsg;
    robj **unsubscribeMsg;
    robj **messageBulk;
}pubsubtype;

/*
 * Get client's global Pub/Sub channels subscription count.
 */
int clientSubscriptionsCount(client *c);

/*
 * Get client's shard level Pub/Sub channels subscription count.
 */
int clientShardSubscriptionsCount(client *c);

/*
 * Get client's global Pub/Sub channels dict.
 */
dict* getClientPubSubChannels(client *c);

/*
 * Get client's shard level Pub/Sub channels dict.
 */
dict* getClientPubSubShardChannels(client *c);

/*
 * Get list of channels client is subscribed to.
 * If a pattern is provided, the subset of channels is returned
 * matching the pattern.
 */
void channelList(client *c, sds pat, kvstore *pubsub_channels);

/* Sentinel "user" for subscriptions that originated while the client had no ACL
 * user (c->user == NULL: e.g. CLIENT_MASTER, internal/module contexts). It is a
 * static object that is never registered in the ACL rax, so no ACL operation can
 * match or dereference it. It is only ever written as a *stamped* provenance
 * value (see pubsubStampCurrentUser) — never as a live current identity. */
static user pubsubNoAuthUser;

static int pubsubUserIsNoAuth(user *u) {
    return u == &pubsubNoAuthUser;
}

/* Effective ACL owner of a client subscription entry. Never returns NULL:
 *   - a stamped value             -> that user* (a real user, or the sentinel)
 *   - NULL value, real c->user    -> c->user (owned by the current identity)
 *   - NULL value, c->user == NULL -> the no-auth sentinel
 * A NULL c->user resolves to the sentinel because such a subscription is owned
 * by a no-auth context — the same thing a stamped sentinel denotes. Callers can
 * therefore compare or pass the result to pubsubUserIsNoAuth() without a NULL
 * guard; it never matches a real registered user. */
static user *pubsubEntryOwner(client *c, dictEntry *de) {
    user *stamped = dictGetVal(de);
    if (stamped) return stamped;
    return c->user ? c->user : &pubsubNoAuthUser;
}

/* Return 1 if the client holds any Pub/Sub subscription whose provenance was
 * stamped with user `u` (i.e. created while authenticated as `u`, before the
 * client switched identity). Subscriptions owned by the *current* user are
 * caught separately via c->user == u, so this only scans stamped values. Uses
 * the CLIENT_PUBSUB_REAUTHED hint: with no stamps there is nothing to scan.
 * Used by ACL DELUSER (ACLFreeUserAndKillClients). */
int pubsubClientHasStampedOwner(client *c, user *u) {
    if (!(c->flags & CLIENT_PUBSUB_REAUTHED)) return 0;
    dict *dicts[3] = { c->pubsub_patterns, c->pubsub_channels, c->pubsubshard_channels };
    for (int i = 0; i < 3; i++) {
        dict *d = dicts[i];
        if (dictSize(d) == 0) continue;
        dictIterator di;
        dictEntry *de;
        dictInitIterator(&di, d);
        while ((de = dictNext(&di)) != NULL) {
            if (dictGetVal(de) == u) {
                dictResetIterator(&di);
                return 1;
            }
        }
        dictResetIterator(&di);
    }
    return 0;
}

/* Return 1 if any subscription in dict `d` whose effective owner is `owner` is
 * denied by the `upcoming` channel list. */
int pubsubDictHasDeniedSubForOwner(client *c, dict *d, user *owner,
                                    list *upcoming, int is_pattern)
{
    if (dictSize(d) == 0) return 0;
    dictIterator di;
    dictEntry *de;
    int denied = 0;
    dictInitIterator(&di, d);
    while (!denied && ((de = dictNext(&di)) != NULL)) {
        if (pubsubEntryOwner(c, de) != owner) continue;
        robj *o = dictGetKey(de);
        int res = ACLCheckChannelAgainstList(upcoming, o->ptr, sdslen(o->ptr), is_pattern);
        denied = (res == ACL_DENIED_CHANNEL);
    }
    dictResetIterator(&di);
    return denied;
}

/* ACL LOAD phase 1 (read-only): validate a client's Pub/Sub subscriptions
 * against the freshly-loaded ACL. Returns C_OK if the client may keep all its
 * subscriptions, or C_ERR if it must be killed because a provenance user
 * disappeared or a still-held subscription is no longer permitted.
 *
 * Each subscription's owner is its stamped provenance user*, or c->user while
 * the stored value is still NULL. `user_channels` caches getUpcomingChannelList()
 * results keyed by owner name. The ACL owner-resolution and channel-permission
 * helpers this drives (pubsubACLLoadResolveOwner, getUpcomingChannelList,
 * ACLCheckChannelAgainstList) are exported from acl.c. */
static int pubsubACLLoadValidateClient(client *c, rax *old_users, rax *user_channels) {
    dict *dicts[3] = { c->pubsub_patterns, c->pubsub_channels, c->pubsubshard_channels };
    int is_pattern[3] = { 1, 0, 0 };
    for (int i = 0; i < 3; i++) {
        dict *d = dicts[i];
        if (dictSize(d) == 0) continue;
        dictIterator di;
        dictEntry *de;
        dictInitIterator(&di, d);
        while ((de = dictNext(&di)) != NULL) {
            user *owner = pubsubEntryOwner(c, de);
            /* No-auth-origin subscriptions are never ACL channel-restricted. */
            if (pubsubUserIsNoAuth(owner)) continue;

            user *old_owner = NULL, *new_owner = NULL;
            aclLoadOwnerStatus st =
                pubsubACLLoadResolveOwner(owner, old_users, &old_owner, &new_owner);
            /* Module/external users are not governed by ACL LOAD; skip them. */
            if (st == ACL_LOAD_OWNER_UNMANAGED) continue;
            /* A registered ACL user disappeared: the client must be killed. */
            if (st == ACL_LOAD_OWNER_GONE) {
                dictResetIterator(&di);
                return C_ERR;
            }

            /* Cache the upcoming channel list per managed owner. Keyed by owner
             * name, which is safe because only registry users (unique names)
             * reach here — module users, which may collide on name, were
             * skipped above by the pointer-identity check. */
            list *channels = NULL;
            if (!raxFind(user_channels, (unsigned char*)owner->name, sdslen(owner->name), (void**)&channels)) {
                channels = getUpcomingChannelList(new_owner, old_owner);
                raxInsert(user_channels, (unsigned char*)owner->name, sdslen(owner->name), channels, NULL);
            }
            /* A NULL upcoming list means the new permissions are a superset of
             * the old ones for this owner, so nothing can be violated. */
            if (channels != NULL) {
                robj *o = dictGetKey(de);
                if (ACLCheckChannelAgainstList(channels, o->ptr, sdslen(o->ptr), is_pattern[i])
                        == ACL_DENIED_CHANNEL) {
                    dictResetIterator(&di);
                    return C_ERR;
                }
            }
        }
        dictResetIterator(&di);
    }
    return C_OK;
}

/* ACL LOAD phase 2 (mutate): after the client survived validation, translate
 * every stamped provenance value from its old user object to the freshly-loaded
 * object of the same identity. NULL values (owned by the current user, which the
 * caller reassigns) and the no-auth sentinel are left untouched, as are module/
 * external users, which ACL LOAD does not own. */
static void pubsubACLLoadRekeyDict(dict *d, rax *old_users) {
    if (dictSize(d) == 0) return;
    dictIterator di;
    dictEntry *de;
    dictInitIterator(&di, d);
    while ((de = dictNext(&di)) != NULL) {
        user *stamped = dictGetVal(de);
        if (stamped == NULL || pubsubUserIsNoAuth(stamped)) continue;
        user *old_owner = NULL, *new_owner = NULL;
        aclLoadOwnerStatus st =
            pubsubACLLoadResolveOwner(stamped, old_users, &old_owner, &new_owner);
        if (st == ACL_LOAD_OWNER_UNMANAGED) continue; /* module/external: leave as-is */
        serverAssert(st == ACL_LOAD_OWNER_MANAGED);   /* GONE ruled out by phase 1 */
        dictSetVal(d, de, new_owner);                 /* default rekeys to itself */
    }
    dictResetIterator(&di);
}

static void pubsubACLLoadRekeyClient(client *c, rax *old_users) {
    pubsubACLLoadRekeyDict(c->pubsub_patterns, old_users);
    pubsubACLLoadRekeyDict(c->pubsub_channels, old_users);
    pubsubACLLoadRekeyDict(c->pubsubshard_channels, old_users);
}

/* Reconcile one client's Pub/Sub subscriptions against the freshly-loaded ACL
 * during ACL LOAD. Returns C_OK if the client keeps its subscriptions — in which
 * case any stamped provenance values have been re-keyed to the new user objects —
 * or C_ERR if it must be killed because a provenance user disappeared or a
 * still-held subscription is no longer permitted.
 *
 * Validation (phase 1) is read-only and runs to completion before any re-keying
 * (phase 2), so a rejected client is never left partially re-keyed. Re-keying is
 * skipped for clients that never re-authed while subscribed: they carry no stamps
 * (every value is NULL), so the CLIENT_PUBSUB_REAUTHED hint avoids the walk. */
int pubsubACLLoadReconcileClient(client *c, rax *old_users, rax *user_channels) {
    if (pubsubACLLoadValidateClient(c, old_users, user_channels) == C_ERR)
        return C_ERR;
    if (c->flags & CLIENT_PUBSUB_REAUTHED)
        pubsubACLLoadRekeyClient(c, old_users);
    return C_OK;
}

/*
 * Pub/Sub type for global channels.
 */
pubsubtype pubSubType = {
    .shard = 0,
    .clientPubSubChannels = getClientPubSubChannels,
    .subscriptionCount = clientSubscriptionsCount,
    .serverPubSubChannels = &server.pubsub_channels,
    .subscribeMsg = &shared.subscribebulk,
    .unsubscribeMsg = &shared.unsubscribebulk,
    .messageBulk = &shared.messagebulk,
};

/*
 * Pub/Sub type for shard level channels bounded to a slot.
 */
pubsubtype pubSubShardType = {
    .shard = 1,
    .clientPubSubChannels = getClientPubSubShardChannels,
    .subscriptionCount = clientShardSubscriptionsCount,
    .serverPubSubChannels = &server.pubsubshard_channels,
    .subscribeMsg = &shared.ssubscribebulk,
    .unsubscribeMsg = &shared.sunsubscribebulk,
    .messageBulk = &shared.smessagebulk,
};

/*-----------------------------------------------------------------------------
 * Pubsub client replies API
 *----------------------------------------------------------------------------*/

/* Send a pubsub message of type "message" to the client.
 * Normally 'msg' is a Redis object containing the string to send as
 * message. However if the caller sets 'msg' as NULL, it will be able
 * to send a special message (for instance an Array type) by using the
 * addReply*() API family. */
void addReplyPubsubMessage(client *c, robj *channel, robj *msg, robj *message_bulk) {
    uint64_t old_flags = c->flags;
    c->flags |= CLIENT_PUSHING;
    if (c->resp == 2)
        addReply(c,shared.mbulkhdr[3]);
    else
        addReplyPushLen(c,3);
    addReply(c,message_bulk);
    addReplyBulk(c,channel);
    if (msg) addReplyBulk(c,msg);
    if (!(old_flags & CLIENT_PUSHING)) c->flags &= ~CLIENT_PUSHING;
}

/* Send a pubsub message of type "pmessage" to the client. The difference
 * with the "message" type delivered by addReplyPubsubMessage() is that
 * this message format also includes the pattern that matched the message. */
void addReplyPubsubPatMessage(client *c, robj *pat, robj *channel, robj *msg) {
    uint64_t old_flags = c->flags;
    c->flags |= CLIENT_PUSHING;
    if (c->resp == 2)
        addReply(c,shared.mbulkhdr[4]);
    else
        addReplyPushLen(c,4);
    addReply(c,shared.pmessagebulk);
    addReplyBulk(c,pat);
    addReplyBulk(c,channel);
    addReplyBulk(c,msg);
    if (!(old_flags & CLIENT_PUSHING)) c->flags &= ~CLIENT_PUSHING;
}

/* Send the pubsub subscription notification to the client. */
void addReplyPubsubSubscribed(client *c, robj *channel, pubsubtype type) {
    uint64_t old_flags = c->flags;
    c->flags |= CLIENT_PUSHING;
    if (c->resp == 2)
        addReply(c,shared.mbulkhdr[3]);
    else
        addReplyPushLen(c,3);
    addReply(c,*type.subscribeMsg);
    addReplyBulk(c,channel);
    addReplyLongLong(c,type.subscriptionCount(c));
    if (!(old_flags & CLIENT_PUSHING)) c->flags &= ~CLIENT_PUSHING;
}

/* Send the pubsub unsubscription notification to the client.
 * Channel can be NULL: this is useful when the client sends a mass
 * unsubscribe command but there are no channels to unsubscribe from: we
 * still send a notification. */
void addReplyPubsubUnsubscribed(client *c, robj *channel, pubsubtype type) {
    uint64_t old_flags = c->flags;
    c->flags |= CLIENT_PUSHING;
    if (c->resp == 2)
        addReply(c,shared.mbulkhdr[3]);
    else
        addReplyPushLen(c,3);
    addReply(c, *type.unsubscribeMsg);
    if (channel)
        addReplyBulk(c,channel);
    else
        addReplyNull(c);
    addReplyLongLong(c,type.subscriptionCount(c));
    if (!(old_flags & CLIENT_PUSHING)) c->flags &= ~CLIENT_PUSHING;
}

/* Send the pubsub pattern subscription notification to the client. */
void addReplyPubsubPatSubscribed(client *c, robj *pattern) {
    uint64_t old_flags = c->flags;
    c->flags |= CLIENT_PUSHING;
    if (c->resp == 2)
        addReply(c,shared.mbulkhdr[3]);
    else
        addReplyPushLen(c,3);
    addReply(c,shared.psubscribebulk);
    addReplyBulk(c,pattern);
    addReplyLongLong(c,clientSubscriptionsCount(c));
    if (!(old_flags & CLIENT_PUSHING)) c->flags &= ~CLIENT_PUSHING;
}

/* Send the pubsub pattern unsubscription notification to the client.
 * Pattern can be NULL: this is useful when the client sends a mass
 * punsubscribe command but there are no pattern to unsubscribe from: we
 * still send a notification. */
void addReplyPubsubPatUnsubscribed(client *c, robj *pattern) {
    uint64_t old_flags = c->flags;
    c->flags |= CLIENT_PUSHING;
    if (c->resp == 2)
        addReply(c,shared.mbulkhdr[3]);
    else
        addReplyPushLen(c,3);
    addReply(c,shared.punsubscribebulk);
    if (pattern)
        addReplyBulk(c,pattern);
    else
        addReplyNull(c);
    addReplyLongLong(c,clientSubscriptionsCount(c));
    if (!(old_flags & CLIENT_PUSHING)) c->flags &= ~CLIENT_PUSHING;
}

/*-----------------------------------------------------------------------------
 * Pubsub low level API
 *----------------------------------------------------------------------------*/

/* Return the number of pubsub channels + patterns is handled. */
int serverPubsubSubscriptionCount(void) {
    return kvstoreSize(server.pubsub_channels) + dictSize(server.pubsub_patterns);
}

/* Return the number of pubsub shard level channels is handled. */
int serverPubsubShardSubscriptionCount(void) {
    return kvstoreSize(server.pubsubshard_channels);
}

/* Return the number of channels + patterns a client is subscribed to. */
int clientSubscriptionsCount(client *c) {
    return dictSize(c->pubsub_channels) + dictSize(c->pubsub_patterns);
}

/* Return the number of shard level channels a client is subscribed to. */
int clientShardSubscriptionsCount(client *c) {
    return dictSize(c->pubsubshard_channels);
}

dict* getClientPubSubChannels(client *c) {
    return c->pubsub_channels;
}

dict* getClientPubSubShardChannels(client *c) {
    return c->pubsubshard_channels;
}

/* Return the number of pubsub + pubsub shard level channels
 * a client is subscribed to. */
int clientTotalPubSubSubscriptionCount(client *c) {
    return clientSubscriptionsCount(c) + clientShardSubscriptionsCount(c);
}

void markClientAsPubSub(client *c) {
    if (!(c->flags & CLIENT_PUBSUB)) {
        c->flags |= CLIENT_PUBSUB;
        server.pubsub_clients++;
    }
}

void unmarkClientAsPubSub(client *c) {
    if (c->flags & CLIENT_PUBSUB) {
        c->flags &= ~CLIENT_PUBSUB;
        server.pubsub_clients--;
    }
    /* Callers only reach here once the client holds no subscriptions, so no
     * stamped provenance can remain either. Clear the fast-path hint so ACL
     * scans can skip this client in O(1) again.
     *
     * The read-before-write guard is not an optimization: writing c->flags is
     * only safe for main-thread-resident clients, and this function must stay
     * safe even if reached for an IO-thread-owned victim. A client with
     * CLIENT_PUBSUB_REAUTHED set held live subscriptions when it was stamped
     * (pubsubStampCurrentUser), which marked it CLIENT_PUBSUB and moved it to
     * the main thread for good (isClientMustHandledByMainThread), so the
     * guarded write can never touch an IO-owned client. */
    if (c->flags & CLIENT_PUBSUB_REAUTHED)
        c->flags &= ~CLIENT_PUBSUB_REAUTHED;
}

/* Freeze provenance before an identity switch: stamp every still-NULL
 * subscription value with the client's *current* owner. A NULL value means
 * "owned by whoever c->user is now"; once c->user changes those entries would
 * be misattributed to the new user, so we record the leaving identity here.
 * When c->user is NULL the owner is the no-auth sentinel — a non-NULL, ACL-
 * unmatchable stamp (we cannot stamp NULL, as that is the "current user"
 * marker). Entries already stamped (from an earlier switch) are left as-is. */
static void pubsubStampDict(dict *d, user *owner) {
    if (dictSize(d) == 0) return;
    dictIterator di;
    dictEntry *de;
    dictInitIterator(&di, d);
    while ((de = dictNext(&di)) != NULL) {
        if (dictGetVal(de) == NULL) dictSetVal(d, de, owner);
    }
    dictResetIterator(&di);
}

void pubsubStampCurrentUser(client *c) {
    if (clientTotalPubSubSubscriptionCount(c) == 0) return;
    user *owner = c->user ? c->user : &pubsubNoAuthUser;
    pubsubStampDict(c->pubsub_channels, owner);
    pubsubStampDict(c->pubsub_patterns, owner);
    pubsubStampDict(c->pubsubshard_channels, owner);
    c->flags |= CLIENT_PUBSUB_REAUTHED;
}

/* Subscribe a client to a channel. Returns 1 if the operation succeeded, or
 * 0 if the client was already subscribed to that channel. */
int pubsubSubscribeChannel(client *c, robj *channel, pubsubtype type) {
    dictEntry *de, *existing;
    dict *clients = NULL;
    int retval = 0;
    unsigned int slot = 0;

    /* Add the channel to the client -> channels hash table, with a single
     * lookup: the new entry is created keyed by the caller's object and
     * re-keyed to the canonical server-shared object below. */
    dictEntry *client_de = dictAddRaw(type.clientPubSubChannels(c), channel, NULL);
    if (client_de) { /* Not yet subscribed */
        retval = 1;
        /* Add the client to the channel -> list of clients hash table */
        if (server.cluster_enabled && type.shard) {
            slot = getKeySlot(channel->ptr);
        }

        de = kvstoreDictAddRaw(*type.serverPubSubChannels, slot, channel, &existing);

        if (existing) {
            clients = dictGetVal(existing);
            channel = dictGetKey(existing);
            server.stat_clients_watch_pubsub_shared_overcount += getStringObjectMemory(channel);
        } else {
            clients = dictCreate(&clientDictType);
            kvstoreDictSetVal(*type.serverPubSubChannels, slot, de, clients);
            incrRefCount(channel);
        }

        serverAssert(dictAdd(clients, c, NULL) != DICT_ERR);
        /* Store the canonical (server-shared) channel object in the client's
         * entry — defrag relies on the server kvstore and every subscriber
         * sharing one robj (see defragPubsubScanCallback) — with an explicit
         * NULL value, meaning "owned by whoever c->user is now"; provenance is
         * stamped with a concrete user* only on identity switch (see
         * pubsubStampCurrentUser). dictAddRaw leaves the value uninitialized
         * and flat-lazy reads it, hence the explicit NULL. Content-equal keys
         * hash identically, so the in-place key swap is safe. */
        dictSetKey(type.clientPubSubChannels(c), client_de, channel);
        dictSetVal(type.clientPubSubChannels(c), client_de, NULL);
        incrRefCount(channel);
        c->pubsub_names_mem += getStringObjectMemory(channel);
    }
    /* Notify the client */
    addReplyPubsubSubscribed(c,channel,type);
    return retval;
}

/* Unsubscribe a client from a channel. Returns 1 if the operation succeeded, or
 * 0 if the client was not subscribed to the specified channel. */
int pubsubUnsubscribeChannel(client *c, robj *channel, int notify, pubsubtype type) {
    dictEntry *de;
    dict *clients;
    int retval = 0;
    int slot = 0;

    /* Remove the channel from the client -> channels hash table */
    incrRefCount(channel); /* channel may be just a pointer to the same object
                            we have in the hash tables. Protect it... */
    dictEntry *client_de = dictUnlink(type.clientPubSubChannels(c), channel);
    if (client_de) {
        retval = 1;
        size_t name_mem = getStringObjectMemory(dictGetKey(client_de));
        c->pubsub_names_mem -= name_mem;
        dictFreeUnlinkedEntry(type.clientPubSubChannels(c), client_de);
        /* Remove the client from the channel -> clients list hash table */
        if (server.cluster_enabled && type.shard) {
            /* Compute the slot from the channel directly instead of using getKeySlot(),
             * because the unsubscribe may be triggered by a different client, and
             * getKeySlot() would return the cached slot of that client. */
            slot = keyHashSlot(channel->ptr, sdslen(channel->ptr));
        }
        de = kvstoreDictFind(*type.serverPubSubChannels, slot, channel);
        serverAssertWithInfo(c,NULL,de != NULL);
        clients = dictGetVal(de);
        serverAssertWithInfo(c, NULL, dictDelete(clients, c) == DICT_OK);
        if (dictSize(clients) == 0) {
            /* Free the dict and associated hash entry at all if this was
             * the latest client, so that it will be possible to abuse
             * Redis PUBSUB creating millions of channels. */
            kvstoreDictDelete(*type.serverPubSubChannels, slot, channel);
        } else {
            server.stat_clients_watch_pubsub_shared_overcount -= name_mem;
        }
    }
    /* Notify the client */
    if (notify) {
        addReplyPubsubUnsubscribed(c,channel,type);
    }
    decrRefCount(channel); /* it is finally safe to release it */
    return retval;
}

/* Unsubscribe all shard channels in a slot. */
void pubsubShardUnsubscribeAllChannelsInSlot(unsigned int slot) {
    if (!kvstoreDictSize(server.pubsubshard_channels, slot))
        return;

    dictEntry *de;
    kvstoreDictIterator kvs_di;
    kvstoreInitDictSafeIterator(&kvs_di, server.pubsubshard_channels, slot);
    while ((de = kvstoreDictIteratorNext(&kvs_di)) != NULL) {
        robj *channel = dictGetKey(de);
        dict *clients = dictGetVal(de);
        size_t name_mem = getStringObjectMemory(channel);
        server.stat_clients_watch_pubsub_shared_overcount -= name_mem * (dictSize(clients) - 1);
        /* For each client subscribed to the channel, unsubscribe it. */
        dictIterator iter;
        dictEntry *entry;

        dictInitIterator(&iter, clients);
        while ((entry = dictNext(&iter)) != NULL) {
            client *c = dictGetKey(entry);
            c->pubsub_names_mem -= name_mem;
            updateClientWatchPubsubMemoryUsage(c);
            int retval = dictDelete(c->pubsubshard_channels, channel);
            serverAssertWithInfo(c,channel,retval == DICT_OK);
            addReplyPubsubUnsubscribed(c, channel, pubSubShardType);
            /* If the client has no other pubsub subscription,
             * move out of pubsub mode. */
            if (clientTotalPubSubSubscriptionCount(c) == 0) {
                unmarkClientAsPubSub(c);
            }
        }
        dictResetIterator(&iter);
        kvstoreDictDelete(server.pubsubshard_channels, slot, channel);
    }
    kvstoreResetDictIterator(&kvs_di);
}

/* Subscribe a client to a pattern. Returns 1 if the operation succeeded, or 0 if the client was already subscribed to that pattern. */
int pubsubSubscribePattern(client *c, robj *pattern) {
    dictEntry *de;
    dict *clients;
    int retval = 0;

    de = dictFind(server.pubsub_patterns,pattern);
    if (de) pattern = dictGetKey(de);
    if (dictAdd(c->pubsub_patterns, pattern, NULL) == DICT_OK) {
        retval = 1;
        incrRefCount(pattern);
        c->pubsub_names_mem += getStringObjectMemory(pattern);
        /* Add the client to the pattern -> list of clients hash table */
        if (de == NULL) {
            clients = dictCreate(&clientDictType);
            dictAdd(server.pubsub_patterns,pattern,clients);
            incrRefCount(pattern);
        } else {
            clients = dictGetVal(de);
            server.stat_clients_watch_pubsub_shared_overcount += getStringObjectMemory(pattern);
        }
        serverAssert(dictAdd(clients, c, NULL) != DICT_ERR);
    }
    /* Notify the client */
    addReplyPubsubPatSubscribed(c,pattern);
    return retval;
}

/* Unsubscribe a client from a channel. Returns 1 if the operation succeeded, or
 * 0 if the client was not subscribed to the specified channel. */
int pubsubUnsubscribePattern(client *c, robj *pattern, int notify) {
    dictEntry *de;
    dict *clients;
    int retval = 0;

    incrRefCount(pattern); /* Protect the object. May be the same we remove */
    dictEntry *client_de = dictUnlink(c->pubsub_patterns, pattern);
    if (client_de) {
        retval = 1;
        size_t name_mem = getStringObjectMemory(dictGetKey(client_de));
        c->pubsub_names_mem -= name_mem;
        dictFreeUnlinkedEntry(c->pubsub_patterns, client_de);
        /* Remove the client from the pattern -> clients list hash table */
        de = dictFind(server.pubsub_patterns,pattern);
        serverAssertWithInfo(c,NULL,de != NULL);
        clients = dictGetVal(de);
        serverAssertWithInfo(c, NULL, dictDelete(clients, c) == DICT_OK);
        if (dictSize(clients) == 0) {
            /* Free the dict and associated hash entry at all if this was
             * the latest client. */
            dictDelete(server.pubsub_patterns,pattern);
        } else {
            server.stat_clients_watch_pubsub_shared_overcount -= name_mem;
        }
    }
    /* Notify the client */
    if (notify) addReplyPubsubPatUnsubscribed(c,pattern);
    decrRefCount(pattern);
    return retval;
}

/* Unsubscribe from all the channels. Return the number of channels the
 * client was subscribed to. */
int pubsubUnsubscribeAllChannelsInternal(client *c, int notify, pubsubtype type) {
    int count = 0;
    if (dictSize(type.clientPubSubChannels(c)) > 0) {
        dictIterator di;
        dictEntry *de;

        dictInitSafeIterator(&di, type.clientPubSubChannels(c));
        while((de = dictNext(&di)) != NULL) {
            robj *channel = dictGetKey(de);

            count += pubsubUnsubscribeChannel(c,channel,notify,type);
        }
        dictResetIterator(&di);
    }
    /* We were subscribed to nothing? Still reply to the client. */
    if (notify && count == 0) {
        addReplyPubsubUnsubscribed(c,NULL,type);
    }
    return count;
}

/*
 * Unsubscribe a client from all global channels.
 */
int pubsubUnsubscribeAllChannels(client *c, int notify) {
    int count = pubsubUnsubscribeAllChannelsInternal(c,notify,pubSubType);
    return count;
}

/*
 * Unsubscribe a client from all shard subscribed channels.
 */
int pubsubUnsubscribeShardAllChannels(client *c, int notify) {
    int count = pubsubUnsubscribeAllChannelsInternal(c, notify, pubSubShardType);
    return count;
}

/* Unsubscribe from all the patterns. Return the number of patterns the
 * client was subscribed from. */
int pubsubUnsubscribeAllPatterns(client *c, int notify) {
    int count = 0;

    if (dictSize(c->pubsub_patterns) > 0) {
        dictIterator di;
        dictEntry *de;

        dictInitSafeIterator(&di, c->pubsub_patterns);
        while ((de = dictNext(&di)) != NULL) {
            robj *pattern = dictGetKey(de);
            count += pubsubUnsubscribePattern(c, pattern, notify);
        }
        dictResetIterator(&di);
    }

    /* We were subscribed to nothing? Still reply to the client. */
    if (notify && count == 0) addReplyPubsubPatUnsubscribed(c,NULL);
    return count;
}

/*-----------------------------------------------------------------------------
 * Hot channels: the tracking session of PUBSUB HOTCHANNELS
 *----------------------------------------------------------------------------*/

/* The metrics that a session can rank the channels by. */
enum {
    HOTCHANNELS_PUBLISHED_MESSAGES,
    HOTCHANNELS_DELIVERED_MESSAGES,
    HOTCHANNELS_DELIVERED_BYTES,
    HOTCHANNELS_METRICS /* The number of metrics */
};

/* What a session keeps for one kind of channel. Each array has one element
 * for each metric. */
typedef struct hotChannelsKind {
    chkTopK *topk[HOTCHANNELS_METRICS];     /* The list, NULL if not selected */
    long long total[HOTCHANNELS_METRICS];   /* Over all the messages */
    long long sampled[HOTCHANNELS_METRICS]; /* Over the sampled messages */
} hotChannelsKind;

struct pubsubHotChannels {
    int active;              /* 1 while the session tracks messages */
    int count;               /* Rows of each list in the reply of GET */
    int sample_ratio;        /* One message in 'sample_ratio' is sampled */
    mstime_t start;          /* Unix time in milliseconds */
    mstime_t duration;       /* In milliseconds. While active: the time after
                              * which the session stops, 0 for no limit. After
                              * the stop: for how long the session ran. */
    hotChannelsKind kind[2]; /* Regular channels, then sharded channels */
};

/* Start a session. 'metrics' has the bit of each selected metric set. */
static pubsubHotChannels *hotChannelsCreate(int metrics, int count, int sample_ratio, mstime_t duration) {
    pubsubHotChannels *hot = zcalloc(sizeof(*hot));
    for (int sharded = 0; sharded < 2; sharded++) {
        for (int j = 0; j < HOTCHANNELS_METRICS; j++) {
            if (!(metrics & (1 << j))) continue;
            /* The sizes are those of HOTKEYS. For a better accuracy a list
             * keeps ten times the names that GET returns. */
            hot->kind[sharded].topk[j] = chkTopKCreate(count * 10,
                nearestNextPowerOf2((unsigned)count * 100), 1.08);
        }
    }
    hot->active = 1;
    hot->count = count;
    hot->sample_ratio = sample_ratio;
    hot->start = server.mstime;
    hot->duration = duration;
    return hot;
}

/* TEMPORARY, for the performance run only, never to be merged: start a
 * session when the server starts, so that every publish takes the tracked
 * path. The session is the one of "PUBSUB HOTCHANNELS START METRICS 3
 * PUBLISHED-MESSAGES DELIVERED-MESSAGES DELIVERED-BYTES": the three metrics,
 * COUNT 10, every message tracked, no DURATION. */
void pubsubHotChannelsStartForPerfRun(void) {
    server.pubsub_hotchannels = hotChannelsCreate((1 << HOTCHANNELS_METRICS) - 1, 10, 1, 0);
}

static void hotChannelsRelease(pubsubHotChannels *hot) {
    if (!hot) return;
    for (int sharded = 0; sharded < 2; sharded++) {
        for (int j = 0; j < HOTCHANNELS_METRICS; j++) {
            if (hot->kind[sharded].topk[j]) chkTopKRelease(hot->kind[sharded].topk[j]);
        }
    }
    zfree(hot);
}

/* End the tracking. The result stays available to GET. */
static void hotChannelsStop(pubsubHotChannels *hot) {
    hot->active = 0;
    hot->duration = server.mstime - hot->start;
}

/* Stop the session when its duration has passed. serverCron() calls it. */
void pubsubHotChannelsCron(void) {
    pubsubHotChannels *hot = server.pubsub_hotchannels;
    if (!hot || !hot->active || hot->duration == 0) return;
    if (server.mstime - hot->start >= hot->duration) hotChannelsStop(hot);
}

/* Return the memory that the session uses. */
size_t pubsubHotChannelsMemoryUsage(void) {
    pubsubHotChannels *hot = server.pubsub_hotchannels;
    if (!hot) return 0;
    size_t size = sizeof(*hot);
    for (int sharded = 0; sharded < 2; sharded++) {
        for (int j = 0; j < HOTCHANNELS_METRICS; j++) {
            size += chkTopKGetMemoryUsage(hot->kind[sharded].topk[j]);
        }
    }
    return size;
}

/* Track one message in a running session. 'deliveries' and 'bytes' are what
 * was queued for its subscribers. */
static void hotChannelsTrack(pubsubHotChannels *hot, int sharded, char *channel, size_t len,
                             long long deliveries, long long bytes)
{
    hotChannelsKind *kind = &hot->kind[sharded ? 1 : 0];
    long long weight[HOTCHANNELS_METRICS] = {
        [HOTCHANNELS_PUBLISHED_MESSAGES] = 1,
        [HOTCHANNELS_DELIVERED_MESSAGES] = deliveries,
        [HOTCHANNELS_DELIVERED_BYTES] = bytes,
    };
    int sampled = hot->sample_ratio == 1 ||
                  (double)rand() / RAND_MAX < 1.0 / hot->sample_ratio;

    for (int j = 0; j < HOTCHANNELS_METRICS; j++) {
        kind->total[j] += weight[j];
        if (!sampled) continue;
        kind->sampled[j] += weight[j];
        if (!kind->topk[j]) continue;
        /* An update with a weight of zero changes nothing. So a message with
         * no delivery adds only to the list of the published messages. */
        sds expelled = chkTopKUpdate(kind->topk[j], channel, len, weight[j]);
        if (expelled) sdsfree(expelled);
    }
}

/* Track a message that the cluster bus drops because this node has no
 * subscriber. It has no delivery. */
void pubsubHotChannelsTrackDropped(int sharded, char *channel, size_t len) {
    pubsubHotChannels *hot = server.pubsub_hotchannels;
    if (hot && hot->active) hotChannelsTrack(hot, sharded, channel, len, 0, 0);
}

/* Count a published message with a payload of 'len' bytes. The cluster bus
 * calls it for a message that it drops because this node has no subscriber. */
void pubsubCountPublished(int sharded, size_t len) {
    pubsubStats *stats = &server.stat_pubsub;
    pubsubTotal *published = sharded ? &stats->shard_published : &stats->published;
    published->messages++;
    published->bytes += len;
}

/* Count in 'total' the reply just queued for the subscriber 'c'. 'before' is
 * c->net_output_bytes_curr_cmd as it was before the reply. Nothing is queued
 * for a client that is being closed, and then there is no delivery to count. */
static inline void pubsubCountDelivery(pubsubTotal *total, client *c, size_t before) {
    size_t queued = c->net_output_bytes_curr_cmd - before;
    if (queued == 0) return;
    total->messages++;
    total->bytes += queued;
}

/*
 * Publish a message to all the subscribers. 'notification' is 1 for a keyspace
 * notification, which is counted apart from the messages that users publish.
 */
int pubsubPublishMessageInternal(robj *channel, robj *message, pubsubtype type, int notification) {
    int receivers = 0;
    dictEntry *de;
    dictIterator di;
    unsigned int slot = 0;
    pubsubStats *stats = &server.stat_pubsub;
    pubsubTotal *delivered = type.shard ? &stats->shard_delivered : &stats->delivered;
    pubsubTotal *pattern_delivered = &stats->pattern_delivered;

    if (notification) {
        delivered = pattern_delivered = &stats->notify_delivered;
    } else {
        pubsubCountPublished(type.shard, stringObjectLen(message));
    }

    /* Send to clients listening for that channel */
    if (server.cluster_enabled && type.shard) {
        slot = keyHashSlot(channel->ptr, sdslen(channel->ptr));
    }
    de = kvstoreDictFind(*type.serverPubSubChannels, slot, channel);
    if (de) {
        dict *clients = dictGetVal(de);
        dictEntry *entry;
        dictIterator iter;

        dictInitIterator(&iter, clients);
        while ((entry = dictNext(&iter)) != NULL) {
            client *c = dictGetKey(entry);
            size_t before = c->net_output_bytes_curr_cmd;
            addReplyPubsubMessage(c,channel,message,*type.messageBulk);
            /* Count before the slot stats call resets the client's bytes. */
            pubsubCountDelivery(delivered, c, before);
            if (clusterSlotStatsEnabled(CLUSTER_SLOT_STATS_NET))
                clusterSlotStatsAddNetworkBytesOutForShardedPubSubInternalPropagation(c, slot);
            updateClientMemUsageAndBucket(c);
            receivers++;
        }
        dictResetIterator(&iter);
    }

    if (type.shard) {
        /* Shard pubsub ignores patterns. */
        return receivers;
    }

    /* Send to clients listening to matching channels */
    if (dictSize(server.pubsub_patterns) > 0) {
        channel = getDecodedObject(channel);
        dictInitIterator(&di, server.pubsub_patterns);
        while((de = dictNext(&di)) != NULL) {
            robj *pattern = dictGetKey(de);
            dict *clients = dictGetVal(de);
            if (!stringmatchlen((char*)pattern->ptr,
                                sdslen(pattern->ptr),
                                (char*)channel->ptr,
                                sdslen(channel->ptr),0)) continue;

            dictEntry *entry;
            dictIterator iter;

            dictInitIterator(&iter, clients);
            while ((entry = dictNext(&iter)) != NULL) {
                client *c = dictGetKey(entry);
                size_t before = c->net_output_bytes_curr_cmd;
                addReplyPubsubPatMessage(c,pattern,channel,message);
                pubsubCountDelivery(pattern_delivered, c, before);
                updateClientMemUsageAndBucket(c);
                receivers++;
            }
            dictResetIterator(&iter);
        }
        decrRefCount(channel);
        dictResetIterator(&di);
    }
    return receivers;
}

/* Return the deliveries so far of the regular or of the sharded messages. */
static pubsubTotal pubsubDeliveredTotal(int sharded) {
    pubsubStats *stats = &server.stat_pubsub;
    if (sharded) return stats->shard_delivered;
    pubsubTotal total = stats->delivered;
    total.messages += stats->pattern_delivered.messages;
    total.bytes += stats->pattern_delivered.bytes;
    return total;
}

/* Publish a message that a running session tracks. The deliveries of the
 * message are the growth of the server's totals across the publish. The
 * function is not inlined, so that with no session a publish pays only for
 * the check in pubsubPublishMessage(). */
__attribute__((noinline))
static int hotChannelsPublish(pubsubHotChannels *hot, robj *channel, robj *message, int sharded) {
    pubsubTotal before = pubsubDeliveredTotal(sharded);
    int receivers = pubsubPublishMessageInternal(channel, message, sharded? pubSubShardType : pubSubType, 0);
    pubsubTotal after = pubsubDeliveredTotal(sharded);
    channel = getDecodedObject(channel);
    hotChannelsTrack(hot, sharded, channel->ptr, sdslen(channel->ptr),
                     after.messages - before.messages, after.bytes - before.bytes);
    decrRefCount(channel);
    return receivers;
}

/* Publish a message to all the subscribers. */
int pubsubPublishMessage(robj *channel, robj *message, int sharded) {
    pubsubHotChannels *hot = server.pubsub_hotchannels;
    if (unlikely(hot && hot->active)) return hotChannelsPublish(hot, channel, message, sharded);
    return pubsubPublishMessageInternal(channel, message, sharded? pubSubShardType : pubSubType, 0);
}

/* Publish a keyspace notification to all the subscribers. */
int pubsubPublishKeyspaceNotification(robj *channel, robj *message) {
    return pubsubPublishMessageInternal(channel, message, pubSubType, 1);
}

/*-----------------------------------------------------------------------------
 * Pubsub commands implementation
 *----------------------------------------------------------------------------*/

/* SUBSCRIBE channel [channel ...] */
void subscribeCommand(client *c) {
    int j;
    if ((c->flags & CLIENT_DENY_BLOCKING) && !(c->flags & CLIENT_MULTI)) {
        /**
         * A client that has CLIENT_DENY_BLOCKING flag on
         * expect a reply per command and so can not execute subscribe.
         *
         * Notice that we have a special treatment for multi because of
         * backward compatibility
         */
        addReplyError(c, "SUBSCRIBE isn't allowed for a DENY BLOCKING client");
        return;
    }
    for (j = 1; j < c->argc; j++)
        pubsubSubscribeChannel(c,c->argv[j],pubSubType);
    markClientAsPubSub(c);
}

/* UNSUBSCRIBE [channel ...] */
void unsubscribeCommand(client *c) {
    if (c->argc == 1) {
        pubsubUnsubscribeAllChannels(c,1);
    } else {
        int j;

        for (j = 1; j < c->argc; j++)
            pubsubUnsubscribeChannel(c,c->argv[j],1,pubSubType);
    }
    if (clientTotalPubSubSubscriptionCount(c) == 0) {
        unmarkClientAsPubSub(c);
    }
}

/* PSUBSCRIBE pattern [pattern ...] */
void psubscribeCommand(client *c) {
    int j;
    if ((c->flags & CLIENT_DENY_BLOCKING) && !(c->flags & CLIENT_MULTI)) {
        /**
         * A client that has CLIENT_DENY_BLOCKING flag on
         * expect a reply per command and so can not execute subscribe.
         *
         * Notice that we have a special treatment for multi because of
         * backward compatibility
         */
        addReplyError(c, "PSUBSCRIBE isn't allowed for a DENY BLOCKING client");
        return;
    }

    for (j = 1; j < c->argc; j++)
        pubsubSubscribePattern(c,c->argv[j]);
    markClientAsPubSub(c);
}

/* PUNSUBSCRIBE [pattern [pattern ...]] */
void punsubscribeCommand(client *c) {
    if (c->argc == 1) {
        pubsubUnsubscribeAllPatterns(c,1);
    } else {
        int j;

        for (j = 1; j < c->argc; j++)
            pubsubUnsubscribePattern(c,c->argv[j],1);
    }
    if (clientTotalPubSubSubscriptionCount(c) == 0) {
        unmarkClientAsPubSub(c);
    }
}

/* This function wraps pubsubPublishMessage and also propagates the message to cluster.
 * Used by the commands PUBLISH/SPUBLISH and their respective module APIs.*/
int pubsubPublishMessageAndPropagateToCluster(robj *channel, robj *message, int sharded) {
    int receivers = pubsubPublishMessage(channel, message, sharded);
    if (server.cluster_enabled)
        clusterPropagatePublish(channel, message, sharded);
    return receivers;
}

/* PUBLISH <channel> <message> */
void publishCommand(client *c) {
    if (server.sentinel_mode) {
        sentinelPublishCommand(c);
        return;
    }

    int receivers = pubsubPublishMessageAndPropagateToCluster(c->argv[1],c->argv[2],0);
    if (!server.cluster_enabled)
        forceCommandPropagation(c,PROPAGATE_REPL);
    addReplyLongLong(c,receivers);
}

/* The name of each metric in the METRICS option, and its fields in the reply
 * of GET. */
static const struct {
    const char *option, *total, *sampled, *list;
} hotchannels_metrics[HOTCHANNELS_METRICS] = {
    [HOTCHANNELS_PUBLISHED_MESSAGES] = {"PUBLISHED-MESSAGES", "published-messages",
        "sampled-published-messages", "by-published-messages"},
    [HOTCHANNELS_DELIVERED_MESSAGES] = {"DELIVERED-MESSAGES", "delivered-messages",
        "sampled-delivered-messages", "by-delivered-messages"},
    [HOTCHANNELS_DELIVERED_BYTES] = {"DELIVERED-BYTES", "delivered-bytes",
        "sampled-delivered-bytes", "by-delivered-bytes"},
};

/* Reply with one list. A row is the channel name, its total and the number of
 * clients that are subscribed to the channel now. */
static void addReplyHotChannelsList(client *c, chkTopK *topk, int count, int sharded) {
    chkHeapBucket *list = chkTopKList(topk);
    int rows = 0;
    while (rows < count && list[rows].count != 0) rows++;

    addReplyArrayLen(c, rows);
    for (int i = 0; i < rows; i++) {
        sds name = list[i].item;
        robj *channel = createStringObject(name, sdslen(name));
        dict *clients = sharded ?
            kvstoreDictFetchValue(server.pubsubshard_channels, calculateKeySlot(name), channel) :
            kvstoreDictFetchValue(server.pubsub_channels, 0, channel);
        addReplyArrayLen(c, 3);
        addReplyBulk(c, channel);
        addReplyLongLong(c, list[i].count);
        addReplyLongLong(c, clients ? dictSize(clients) : 0);
        decrRefCount(channel);
    }
    zfree(list);
}

/* Reply with the totals and the lists of one kind of channel. */
static void addReplyHotChannelsKind(client *c, pubsubHotChannels *hot, int sharded) {
    hotChannelsKind *kind = &hot->kind[sharded];
    int sampling = hot->sample_ratio > 1;
    int fields = HOTCHANNELS_METRICS * (sampling ? 2 : 1);
    for (int j = 0; j < HOTCHANNELS_METRICS; j++) fields += kind->topk[j] != NULL;

    addReplyMapLen(c, fields);
    for (int j = 0; j < HOTCHANNELS_METRICS; j++) {
        addReplyBulkCString(c, hotchannels_metrics[j].total);
        addReplyLongLong(c, kind->total[j]);
    }
    for (int j = 0; sampling && j < HOTCHANNELS_METRICS; j++) {
        addReplyBulkCString(c, hotchannels_metrics[j].sampled);
        addReplyLongLong(c, kind->sampled[j]);
    }
    for (int j = 0; j < HOTCHANNELS_METRICS; j++) {
        if (!kind->topk[j]) continue;
        addReplyBulkCString(c, hotchannels_metrics[j].list);
        addReplyHotChannelsList(c, kind->topk[j], hot->count, sharded);
    }
}

/* PUBSUB HOTCHANNELS GET. As for HOTKEYS GET, the reply is an array with one
 * map, so that the replies of several nodes can be put together. */
static void addReplyHotChannels(client *c, pubsubHotChannels *hot) {
    addReplyArrayLen(c, 1);
    addReplyMapLen(c, 6);
    addReplyBulkCString(c, "tracking-active");
    addReplyLongLong(c, hot->active);
    addReplyBulkCString(c, "sample-ratio");
    addReplyLongLong(c, hot->sample_ratio);
    addReplyBulkCString(c, "collection-start-time-unix-ms");
    addReplyLongLong(c, hot->start);
    addReplyBulkCString(c, "collection-duration-ms");
    addReplyLongLong(c, hot->active ? server.mstime - hot->start : hot->duration);
    addReplyBulkCString(c, "channels");
    addReplyHotChannelsKind(c, hot, 0);
    addReplyBulkCString(c, "shard-channels");
    addReplyHotChannelsKind(c, hot, 1);
}

/* PUBSUB HOTCHANNELS START. Its options start at c->argv[3]. */
static void hotChannelsStartCommand(client *c) {
    if (server.pubsub_hotchannels && server.pubsub_hotchannels->active) {
        addReplyError(c, "hot channel tracking session already in progress");
        return;
    }

    /* METRICS is required and has to be the first option. */
    if (c->argc < 5 || strcasecmp(c->argv[3]->ptr, "metrics")) {
        addReplyError(c, "METRICS parameter is required");
        return;
    }
    long nmetrics;
    char err[64];
    snprintf(err, sizeof(err), "METRICS count must be between 1 and %d", HOTCHANNELS_METRICS);
    if (getRangeLongFromObjectOrReply(c, c->argv[4], 1, HOTCHANNELS_METRICS, &nmetrics, err) != C_OK)
        return;
    if (c->argc < 5 + nmetrics) {
        addReplyError(c, "METRICS count does not match number of metric types provided");
        return;
    }

    int metrics = 0;
    int j = 5;
    for (; j < 5 + nmetrics; j++) {
        int m = 0;
        while (m < HOTCHANNELS_METRICS && strcasecmp(c->argv[j]->ptr, hotchannels_metrics[m].option)) m++;
        if (m == HOTCHANNELS_METRICS) {
            addReplyError(c, "METRICS must be PUBLISHED-MESSAGES, DELIVERED-MESSAGES or DELIVERED-BYTES");
            return;
        }
        if (metrics & (1 << m)) {
            addReplyErrorFormat(c, "METRICS %s defined more than once", hotchannels_metrics[m].option);
            return;
        }
        metrics |= 1 << m;
    }

    long count = 10;   /* Rows of each list */
    long duration = 0; /* In seconds, 0 for no automatic stop */
    long ratio = 1;    /* Track every message */
    for (; j < c->argc; j += 2) {
        char *option = c->argv[j]->ptr;
        if (j + 1 == c->argc) {
            addReplyErrorObject(c, shared.syntaxerr);
            return;
        }
        robj *value = c->argv[j+1];
        if (!strcasecmp(option, "count")) {
            if (getRangeLongFromObjectOrReply(c, value, 1, 64, &count,
                    "COUNT must be between 1 and 64") != C_OK) return;
        } else if (!strcasecmp(option, "duration")) {
            if (getRangeLongFromObjectOrReply(c, value, 0, 1000000, &duration,
                    "DURATION must be between 0 and 1000000") != C_OK) return;
        } else if (!strcasecmp(option, "sample")) {
            if (getRangeLongFromObjectOrReply(c, value, 1, INT_MAX, &ratio,
                    "SAMPLE ratio must be positive") != C_OK) return;
        } else {
            addReplyErrorObject(c, shared.syntaxerr);
            return;
        }
    }

    /* A session that has stopped is replaced. */
    hotChannelsRelease(server.pubsub_hotchannels);
    server.pubsub_hotchannels = hotChannelsCreate(metrics, count, ratio, (mstime_t)duration * 1000);
    addReply(c, shared.ok);
}

/* PUBSUB HOTCHANNELS START METRICS count [PUBLISHED-MESSAGES]
 *     [DELIVERED-MESSAGES] [DELIVERED-BYTES] [COUNT k] [DURATION seconds]
 *     [SAMPLE ratio]
 * PUBSUB HOTCHANNELS STOP
 * PUBSUB HOTCHANNELS GET
 * PUBSUB HOTCHANNELS RESET
 *
 * The options and the rules of a session are those of HOTKEYS. */
static void pubsubHotChannelsCommand(client *c) {
    pubsubHotChannels *hot = server.pubsub_hotchannels;
    char *action = c->argv[2]->ptr;

    if (!strcasecmp(action, "start")) {
        hotChannelsStartCommand(c);
    } else if (c->argc != 3) {
        addReplyErrorObject(c, shared.syntaxerr);
    } else if (!strcasecmp(action, "stop")) {
        if (!hot || !hot->active) {
            addReplyNull(c);
            return;
        }
        hotChannelsStop(hot);
        addReply(c, shared.ok);
    } else if (!strcasecmp(action, "get")) {
        if (!hot) {
            addReplyNull(c);
            return;
        }
        addReplyHotChannels(c, hot);
    } else if (!strcasecmp(action, "reset")) {
        if (hot && hot->active) {
            addReplyError(c, "hot channel tracking session in progress, stop tracking first");
            return;
        }
        hotChannelsRelease(hot);
        server.pubsub_hotchannels = NULL;
        addReply(c, shared.ok);
    } else {
        addReplyErrorObject(c, shared.syntaxerr);
    }
}

/* PUBSUB command for Pub/Sub introspection. */
void pubsubCommand(client *c) {
    if (c->argc == 2 && !strcasecmp(c->argv[1]->ptr,"help")) {
        const char *help[] = {
"CHANNELS [<pattern>]",
"    Return the currently active channels matching a <pattern> (default: '*').",
"HOTCHANNELS START METRICS <count> [PUBLISHED-MESSAGES] [DELIVERED-MESSAGES]",
"            [DELIVERED-BYTES] [COUNT <k>] [DURATION <seconds>] [SAMPLE <ratio>]",
"    Start tracking the channels with the most traffic, by the given metrics.",
"HOTCHANNELS STOP",
"    Stop the tracking. The result stays available to GET.",
"HOTCHANNELS GET",
"    Return the result of the tracking.",
"HOTCHANNELS RESET",
"    Free the result of a stopped tracking.",
"NUMPAT",
"    Return number of subscriptions to patterns.",
"NUMSUB [<channel> ...]",
"    Return the number of subscribers for the specified channels, excluding",
"    pattern subscriptions(default: no channels).",
"SHARDCHANNELS [<pattern>]",
"    Return the currently active shard level channels matching a <pattern> (default: '*').",
"SHARDNUMSUB [<shardchannel> ...]",
"    Return the number of subscribers for the specified shard level channel(s)",
NULL
        };
        addReplyHelp(c, help);
    } else if (!strcasecmp(c->argv[1]->ptr,"channels") &&
        (c->argc == 2 || c->argc == 3))
    {
        /* PUBSUB CHANNELS [<pattern>] */
        sds pat = (c->argc == 2) ? NULL : c->argv[2]->ptr;
        channelList(c, pat, server.pubsub_channels);
    } else if (!strcasecmp(c->argv[1]->ptr,"numsub") && c->argc >= 2) {
        /* PUBSUB NUMSUB [Channel_1 ... Channel_N] */
        int j;

        addReplyArrayLen(c,(c->argc-2)*2);
        for (j = 2; j < c->argc; j++) {
            dict *d = kvstoreDictFetchValue(server.pubsub_channels, 0, c->argv[j]);

            addReplyBulk(c,c->argv[j]);
            addReplyLongLong(c, d ? dictSize(d) : 0);
        }
    } else if (!strcasecmp(c->argv[1]->ptr,"hotchannels") && c->argc >= 3) {
        pubsubHotChannelsCommand(c);
    } else if (!strcasecmp(c->argv[1]->ptr,"numpat") && c->argc == 2) {
        /* PUBSUB NUMPAT */
        addReplyLongLong(c,dictSize(server.pubsub_patterns));
    } else if (!strcasecmp(c->argv[1]->ptr,"shardchannels") &&
        (c->argc == 2 || c->argc == 3)) 
    {
        /* PUBSUB SHARDCHANNELS */
        sds pat = (c->argc == 2) ? NULL : c->argv[2]->ptr;
        channelList(c,pat,server.pubsubshard_channels);
    } else if (!strcasecmp(c->argv[1]->ptr,"shardnumsub") && c->argc >= 2) {
        /* PUBSUB SHARDNUMSUB [ShardChannel_1 ... ShardChannel_N] */
        int j;
        addReplyArrayLen(c, (c->argc-2)*2);
        for (j = 2; j < c->argc; j++) {
            unsigned int slot = calculateKeySlot(c->argv[j]->ptr);
            dict *clients = kvstoreDictFetchValue(server.pubsubshard_channels, slot, c->argv[j]);

            addReplyBulk(c,c->argv[j]);
            addReplyLongLong(c, clients ? dictSize(clients) : 0);
        }
    } else {
        addReplySubcommandSyntaxError(c);
    }
}

void channelList(client *c, sds pat, kvstore *pubsub_channels) {
    long mblen = 0;
    void *replylen;
    unsigned int slot_cnt = kvstoreNumDicts(pubsub_channels);

    replylen = addReplyDeferredLen(c);
    for (unsigned int i = 0; i < slot_cnt; i++) {
        if (!kvstoreDictSize(pubsub_channels, i))
            continue;
        dictEntry *de;
        kvstoreDictIterator kvs_di;
        kvstoreInitDictIterator(&kvs_di, pubsub_channels, i);
        while((de = kvstoreDictIteratorNext(&kvs_di)) != NULL) {
            robj *cobj = dictGetKey(de);
            sds channel = cobj->ptr;

            if (!pat || stringmatchlen(pat, sdslen(pat),
                                    channel, sdslen(channel),0))
            {
                addReplyBulk(c,cobj);
                mblen++;
            }
        }
        kvstoreResetDictIterator(&kvs_di);
    }
    setDeferredArrayLen(c,replylen,mblen);
}

/* SPUBLISH <shardchannel> <message> */
void spublishCommand(client *c) {
    int receivers = pubsubPublishMessageAndPropagateToCluster(c->argv[1],c->argv[2],1);
    if (!server.cluster_enabled)
        forceCommandPropagation(c,PROPAGATE_REPL);
    addReplyLongLong(c,receivers);
}

/* SSUBSCRIBE shardchannel [shardchannel ...] */
void ssubscribeCommand(client *c) {
    if (c->flags & CLIENT_DENY_BLOCKING) {
        /* A client that has CLIENT_DENY_BLOCKING flag on
         * expect a reply per command and so can not execute subscribe. */
        addReplyError(c, "SSUBSCRIBE isn't allowed for a DENY BLOCKING client");
        return;
    }

    for (int j = 1; j < c->argc; j++) {
        pubsubSubscribeChannel(c, c->argv[j], pubSubShardType);
    }
    markClientAsPubSub(c);
}

/* SUNSUBSCRIBE [shardchannel [shardchannel ...]] */
void sunsubscribeCommand(client *c) {
    if (c->argc == 1) {
        pubsubUnsubscribeShardAllChannels(c, 1);
    } else {
        for (int j = 1; j < c->argc; j++) {
            pubsubUnsubscribeChannel(c, c->argv[j], 1, pubSubShardType);
        }
    }
    if (clientTotalPubSubSubscriptionCount(c) == 0) {
        unmarkClientAsPubSub(c);
    }
}

size_t pubsubMemOverhead(client *c) {
    /* PubSub patterns */
    size_t mem = dictMemUsage(c->pubsub_patterns);
    /* Global PubSub channels */
    mem += dictMemUsage(c->pubsub_channels);
    /* Sharded PubSub channels */
    mem += dictMemUsage(c->pubsubshard_channels);
    mem += c->pubsub_names_mem;
    return mem;
}

int pubsubTotalSubscriptions(void) {
    return dictSize(server.pubsub_patterns) +
           kvstoreSize(server.pubsub_channels) +
           kvstoreSize(server.pubsubshard_channels);
}
