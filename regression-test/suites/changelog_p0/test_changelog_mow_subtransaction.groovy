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

suite("test_changelog_mow_subtransaction") {
    sql "DROP TABLE IF EXISTS test_changelog_mow_subtransaction_tbl FORCE"
    sql """
        CREATE TABLE test_changelog_mow_subtransaction_tbl (
            id INT,
            v1 INT NOT NULL DEFAULT "0",
            v2 VARCHAR(32) NULL DEFAULT "",
            v3 INT DEFAULT "0"
        )
        UNIQUE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES (
            "replication_num" = "1",
            "enable_unique_key_merge_on_write" = "true",
            "changelog.enable" = "true"
        )
    """

    sql "INSERT INTO test_changelog_mow_subtransaction_tbl VALUES (1, 10, 'init', 100)"

    sql "BEGIN"
    sql "INSERT INTO test_changelog_mow_subtransaction_tbl SELECT 1, 20, 'sub1', 200"
    sql "INSERT INTO test_changelog_mow_subtransaction_tbl SELECT 1, 30, 'sub2', 300"
    sql "DELETE FROM test_changelog_mow_subtransaction_tbl WHERE id = 1"
    sql "INSERT INTO test_changelog_mow_subtransaction_tbl SELECT 1, 40, 'sub4', 400"
    sql "COMMIT"

    order_qt_base "SELECT id, v1, v2, v3 FROM test_changelog_mow_subtransaction_tbl"

    qt_changelog """
        SELECT __DORIS_CHANGELOG_OP__, id, v1, v2, v3
        FROM changelog("table" = "test_changelog_mow_subtransaction_tbl")
        ORDER BY __DORIS_CHANGELOG_TSO__, __DORIS_CHANGELOG_LSN__
    """
}
