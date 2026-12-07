/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import net.hasor.cobble.CollectionUtils;

final class ProtoRecoveryState {
    static final int                      RECOVERY_RCV = 1;
    static final int                      RECOVERY_SND = 1 << 1;
    private      String                   recoveryOwnerId;
    private      String                   recoveryBranchName;
    private      boolean                  pendingRcvRecoveryGlobal;
    private      boolean                  pendingSndRecoveryGlobal;
    private      boolean                  activeRcvRecoveryGlobal;
    private      boolean                  activeSndRecoveryGlobal;
    private      Map<String, Set<String>> pendingRcvRecoveryBranches;
    private      Map<String, Set<String>> pendingSndRecoveryBranches;
    private      Map<String, Set<String>> activeRcvRecoveryBranches;
    private      Map<String, Set<String>> activeSndRecoveryBranches;

    void setupSource(String ownerId, String branchName) {
        this.recoveryOwnerId = ownerId;
        this.recoveryBranchName = branchName;
    }

    void registerRecovery(ProtoRecoveryState sourceState, boolean isRcv) {
        if (sourceState.recoveryOwnerId == null || sourceState.recoveryBranchName == null) {
            this.setPendingRecoveryGlobal(isRcv, true);
            return;
        }

        this.branches(isRcv, false).computeIfAbsent(sourceState.recoveryOwnerId, key -> new LinkedHashSet<>()).add(sourceState.recoveryBranchName);
    }

    int beginRecovery() {
        return this.beginDirectionRecovery(true) | this.beginDirectionRecovery(false);
    }

    void endRecovery() {
        this.clearActiveDirectionRecovery(true);
        this.clearActiveDirectionRecovery(false);
    }

    boolean hasRecovery() {
        return this.hasDirectionRecovery(true) || this.hasDirectionRecovery(false);
    }

    boolean isRecoveringReceive() {
        return this.activeRcvRecoveryGlobal || CollectionUtils.isNotEmpty(this.activeRcvRecoveryBranches);
    }

    boolean hasRecovery(boolean isRcv, String ownerId, String branchName) {
        if (ownerId == null || branchName == null) {
            return this.hasRecoveryGlobal(isRcv) || this.activeRecoveryGlobal(isRcv);
        }

        Map<String, Set<String>> pendingBranches = this.branchesOrNull(isRcv, false);
        Set<String> pendingBranch = pendingBranches != null ? pendingBranches.get(ownerId) : null;
        if (pendingBranch != null && pendingBranch.contains(branchName)) {
            return true;
        }

        Map<String, Set<String>> activeBranches = this.branchesOrNull(isRcv, true);
        Set<String> activeBranch = activeBranches != null ? activeBranches.get(ownerId) : null;
        return activeBranch != null && activeBranch.contains(branchName);
    }

    boolean hasRecovery(boolean isRcv, String ownerId) {
        Map<String, Set<String>> pending = this.branchesOrNull(isRcv, false);
        Map<String, Set<String>> active = this.branchesOrNull(isRcv, true);
        return pending != null && pending.containsKey(ownerId) || active != null && active.containsKey(ownerId);
    }

    String activeRecovery(boolean isRcv, String ownerId) {
        Map<String, Set<String>> activeBranches = this.branchesOrNull(isRcv, true);
        Set<String> branches = activeBranches != null ? activeBranches.get(ownerId) : null;
        return CollectionUtils.isEmpty(branches) ? null : branches.iterator().next();
    }

    private boolean hasDirectionRecovery(boolean isRcv) {
        Map<String, Set<String>> pendingBranches = this.branchesOrNull(isRcv, false);
        return this.hasRecoveryGlobal(isRcv) || CollectionUtils.isNotEmpty(pendingBranches);
    }

    private int beginDirectionRecovery(boolean isRcv) {
        Map<String, Set<String>> pendingBranches = this.branchesOrNull(isRcv, false);
        Map<String, Set<String>> activeBranches = this.branchesOrNull(isRcv, true);

        this.setActiveRecoveryGlobal(isRcv, this.hasRecoveryGlobal(isRcv));
        this.setPendingRecoveryGlobal(isRcv, false);
        if (activeBranches != null) {
            activeBranches.clear();
        }
        if (CollectionUtils.isNotEmpty(pendingBranches)) {
            if (activeBranches == null) {
                activeBranches = this.branches(isRcv, true);
            }
            activeBranches.putAll(pendingBranches);
            pendingBranches.clear();
        }

        boolean hasActiveRecovery = this.activeRecoveryGlobal(isRcv) || CollectionUtils.isNotEmpty(activeBranches);
        if (!hasActiveRecovery) {
            return 0;
        }

        return isRcv ? RECOVERY_RCV : RECOVERY_SND;
    }

    private void clearActiveDirectionRecovery(boolean isRcv) {
        this.setActiveRecoveryGlobal(isRcv, false);
        if (isRcv) {
            if (this.activeRcvRecoveryBranches != null) {
                this.activeRcvRecoveryBranches.clear();
            }
        } else {
            if (this.activeSndRecoveryBranches != null) {
                this.activeSndRecoveryBranches.clear();
            }
        }
    }

    private boolean hasRecoveryGlobal(boolean isRcv) {
        return isRcv ? this.pendingRcvRecoveryGlobal : this.pendingSndRecoveryGlobal;
    }

    private void setPendingRecoveryGlobal(boolean isRcv, boolean state) {
        if (isRcv) {
            this.pendingRcvRecoveryGlobal = state;
        } else {
            this.pendingSndRecoveryGlobal = state;
        }
    }

    private boolean activeRecoveryGlobal(boolean isRcv) {
        return isRcv ? this.activeRcvRecoveryGlobal : this.activeSndRecoveryGlobal;
    }

    private void setActiveRecoveryGlobal(boolean isRcv, boolean state) {
        if (isRcv) {
            this.activeRcvRecoveryGlobal = state;
        } else {
            this.activeSndRecoveryGlobal = state;
        }
    }

    private Map<String, Set<String>> branches(boolean isRcv, boolean active) {
        if (isRcv) {
            if (active) {
                if (this.activeRcvRecoveryBranches == null) {
                    this.activeRcvRecoveryBranches = new LinkedHashMap<>();
                }
                return this.activeRcvRecoveryBranches;
            } else {
                if (this.pendingRcvRecoveryBranches == null) {
                    this.pendingRcvRecoveryBranches = new LinkedHashMap<>();
                }
                return this.pendingRcvRecoveryBranches;
            }
        } else {
            if (active) {
                if (this.activeSndRecoveryBranches == null) {
                    this.activeSndRecoveryBranches = new LinkedHashMap<>();
                }
                return this.activeSndRecoveryBranches;
            } else {
                if (this.pendingSndRecoveryBranches == null) {
                    this.pendingSndRecoveryBranches = new LinkedHashMap<>();
                }
                return this.pendingSndRecoveryBranches;
            }
        }
    }

    private Map<String, Set<String>> branchesOrNull(boolean isRcv, boolean active) {
        if (isRcv) {
            return active ? this.activeRcvRecoveryBranches : this.pendingRcvRecoveryBranches;
        } else {
            return active ? this.activeSndRecoveryBranches : this.pendingSndRecoveryBranches;
        }
    }
}
