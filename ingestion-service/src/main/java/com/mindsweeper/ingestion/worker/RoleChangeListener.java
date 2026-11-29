package com.mindsweeper.ingestion.worker;

public interface RoleChangeListener {

    void onRoleStateChanged(String role, boolean ingestionActive);
}
