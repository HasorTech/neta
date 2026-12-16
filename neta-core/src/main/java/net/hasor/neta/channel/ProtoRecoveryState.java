/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel;
import java.util.IdentityHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import net.hasor.cobble.CollectionUtils;

/** One recovery queue per root pipeline. Child pipelines register their enclosing routes here. */
final class ProtoRecoveryState {
    static final int                      RECOVERY_RCV = 1;
    static final int                      RECOVERY_SND = 1 << 1;
    private      int                      pendingDirections;
    private      int                      activeDirections;
    private      Map<Object, Set<String>> pendingRcv;
    private      Map<Object, Set<String>> pendingSnd;
    private      Map<Object, Set<String>> activeRcv;
    private      Map<Object, Set<String>> activeSnd;

    void registerRecovery(boolean isRcv, Object owner, String branchName) {
        this.pendingDirections |= isRcv ? RECOVERY_RCV : RECOVERY_SND;
        if (owner == null || branchName == null) {
            return;
        }

        // A route belongs to a specific duplex instance, even if another has the same name.
        Map<Object, Set<String>> branches = isRcv ? this.pendingRcv : this.pendingSnd;
        if (branches == null) {
            branches = new IdentityHashMap<>();
            if (isRcv) {
                this.pendingRcv = branches;
            } else {
                this.pendingSnd = branches;
            }
        }
        branches.computeIfAbsent(owner, key -> new LinkedHashSet<>()).add(branchName);
    }

    int beginRecovery() {
        this.activeDirections = this.pendingDirections;
        this.pendingDirections = 0;

        // Keep callbacks registered during this pass for the next one. Reuse the maps
        // cleared by endRecovery without copying the branch sets.
        Map<Object, Set<String>> rcv = this.activeRcv;
        Map<Object, Set<String>> snd = this.activeSnd;
        this.activeRcv = this.pendingRcv;
        this.activeSnd = this.pendingSnd;
        this.pendingRcv = rcv;
        this.pendingSnd = snd;
        return this.activeDirections;
    }

    void endRecovery() {
        this.activeDirections = 0;
        if (this.activeRcv != null) {
            this.activeRcv.clear();
        }
        if (this.activeSnd != null) {
            this.activeSnd.clear();
        }
    }

    boolean hasRecovery() {
        return this.pendingDirections != 0;
    }

    boolean isRecoveringReceive() {
        return (this.activeDirections & RECOVERY_RCV) != 0;
    }

    boolean hasRecovery(boolean isRcv, Object owner, String branchName) {
        return contains(isRcv ? this.pendingRcv : this.pendingSnd, owner, branchName) || contains(isRcv ? this.activeRcv : this.activeSnd, owner, branchName);
    }

    boolean hasRecovery(boolean isRcv, Object owner) {
        Map<Object, Set<String>> pending = isRcv ? this.pendingRcv : this.pendingSnd;
        Map<Object, Set<String>> active = isRcv ? this.activeRcv : this.activeSnd;
        return pending != null && pending.containsKey(owner) || active != null && active.containsKey(owner);
    }

    String activeRecovery(boolean isRcv, Object owner) {
        Map<Object, Set<String>> active = isRcv ? this.activeRcv : this.activeSnd;
        Set<String> branches = active != null ? active.get(owner) : null;
        return CollectionUtils.isEmpty(branches) ? null : branches.iterator().next();
    }

    private static boolean contains(Map<Object, Set<String>> branches, Object owner, String branchName) {
        Set<String> names = branches != null ? branches.get(owner) : null;
        return names != null && names.contains(branchName);
    }
}
