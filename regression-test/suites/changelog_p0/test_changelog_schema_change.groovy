// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

suite("test_changelog_schema_change", "nonConcurrent") {
    sql "DROP TABLE IF EXISTS test_mow_schema_change_with_changelog FORCE"

    sql """
        CREATE TABLE test_mow_schema_change_with_changelog (
            k1 INT,
            k2 INT,
            k3 INT,
            v1 INT,
            v2 VARCHAR(2)
        )
        UNIQUE KEY(k1, k2, k3)
        DISTRIBUTED BY HASH(k1) BUCKETS 1
        PROPERTIES (
            "replication_num" = "1",
            "enable_unique_key_merge_on_write" = "true",
            "light_schema_change" = "true",
            "disable_auto_compaction" = "true",
            "changelog.enable" = "true",
            "changelog.need_historical_value" = "true"
        )
    """

    sql """
        INSERT INTO test_mow_schema_change_with_changelog VALUES
            (1, 1, 1, 10, '10'),
            (2, 2, 2, 20, '20')
    """

    sql "ALTER TABLE test_mow_schema_change_with_changelog ADD COLUMN v3 INT"
    sql "UPDATE test_mow_schema_change_with_changelog SET v2 = '11', v3 = 111 WHERE k1 = 1 AND k2 = 1 AND k3 = 1"
    sql "sync"
    qt_changelog_schema_change_add_column """
        SELECT __DORIS_CHANGELOG_OP__ AS op,
               k1,
               k2,
               k3,
               v1,
               v2,
               v3,
               __DORIS_CHANGELOG_BEFORE_v1__,
               __DORIS_CHANGELOG_BEFORE_v2__,
               __DORIS_CHANGELOG_BEFORE_v3__
        FROM changelog("table" = "test_mow_schema_change_with_changelog")
        ORDER BY __DORIS_CHANGELOG_TSO__, __DORIS_CHANGELOG_LSN__
    """

    sql "ALTER TABLE test_mow_schema_change_with_changelog DROP COLUMN v1"
    sql "INSERT INTO test_mow_schema_change_with_changelog(k1, k2, k3, v2, v3) VALUES (3, 3, 3, '30', 300)"
    sql "sync"
    qt_changelog_schema_change_drop_column """
        SELECT __DORIS_CHANGELOG_OP__ AS op,
               k1,
               k2,
               k3,
               v2,
               v3,
               __DORIS_CHANGELOG_BEFORE_v2__,
               __DORIS_CHANGELOG_BEFORE_v3__
        FROM changelog("table" = "test_mow_schema_change_with_changelog")
        ORDER BY __DORIS_CHANGELOG_TSO__, __DORIS_CHANGELOG_LSN__
    """

    sql "ALTER TABLE test_mow_schema_change_with_changelog ADD COLUMN v1 STRING"
    sql "INSERT INTO test_mow_schema_change_with_changelog(k1, k2, k3, v1, v2, v3) VALUES (4, 4, 4, '40', '40', 400)"
    sql "UPDATE test_mow_schema_change_with_changelog SET v1 = '33' WHERE k1 = 3 AND k2 = 3 AND k3 = 3"
    sql "sync"
    qt_changelog_schema_change_add_back_column """
        SELECT __DORIS_CHANGELOG_OP__ AS op,
               k1,
               k2,
               k3,
               v1,
               v2,
               v3,
               __DORIS_CHANGELOG_BEFORE_v1__,
               __DORIS_CHANGELOG_BEFORE_v2__,
               __DORIS_CHANGELOG_BEFORE_v3__
        FROM changelog("table" = "test_mow_schema_change_with_changelog")
        ORDER BY __DORIS_CHANGELOG_TSO__, __DORIS_CHANGELOG_LSN__
    """

    test {
        sql "ALTER TABLE test_mow_schema_change_with_changelog MODIFY COLUMN v2 VARCHAR(10)"
        exception "Not allowed to perform current operation on Table With changelog"
    }

    // Case-insensitive AFTER <lastKeyCol> and AFTER <valueCol> must keep base and changelog columns aligned.
    sql "DROP STREAM IF EXISTS test_mow_sc_after_key_stream FORCE"
    sql "DROP TABLE IF EXISTS test_mow_sc_after_key_case FORCE"
    sql """
        CREATE TABLE test_mow_sc_after_key_case (
            k1 INT,
            v1 INT
        )
        UNIQUE KEY(k1)
        DISTRIBUTED BY HASH(k1) BUCKETS 1
        PROPERTIES (
            "replication_num" = "1",
            "enable_unique_key_merge_on_write" = "true",
            "light_schema_change" = "true",
            "disable_auto_compaction" = "true",
            "changelog.enable" = "true",
            "changelog.need_historical_value" = "true"
        )
    """
    sql """
        CREATE STREAM test_mow_sc_after_key_stream
        ON TABLE test_mow_sc_after_key_case
        PROPERTIES ('type' = 'detail')
    """
    sql "INSERT INTO test_mow_sc_after_key_case VALUES (1, 100)"
    sql "ALTER TABLE test_mow_sc_after_key_case ADD COLUMN v_head VARCHAR(16) AFTER K1"
    sql "ALTER TABLE test_mow_sc_after_key_case ADD COLUMN v_tail INT AFTER V1"
    sql "INSERT INTO test_mow_sc_after_key_case VALUES (2, 'h2', 200, 2000)"
    sql "UPDATE test_mow_sc_after_key_case SET v_head = 'h1', v1 = 101, v_tail = 1001 WHERE k1 = 1"
    sql "sync"

    order_qt_after_key_case_base "SELECT k1, v_head, v1, v_tail FROM test_mow_sc_after_key_case"
    order_qt_after_key_case_stream """
        SELECT k1, v_head, v1, v_tail, __DORIS_STREAM_CHANGE_TYPE_COL__
        FROM test_mow_sc_after_key_stream
    """
    qt_after_key_case_tvf """
        SELECT __DORIS_CHANGELOG_OP__ AS op,
               k1,
               v_head,
               v1,
               v_tail,
               __DORIS_CHANGELOG_BEFORE_v_head__,
               __DORIS_CHANGELOG_BEFORE_v1__,
               __DORIS_CHANGELOG_BEFORE_v_tail__
        FROM changelog("table" = "test_mow_sc_after_key_case")
        ORDER BY __DORIS_CHANGELOG_TSO__, __DORIS_CHANGELOG_LSN__
    """
}
