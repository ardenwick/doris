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

suite("test_mow_null_sequence_int_min") {
    sql """ DROP TABLE IF EXISTS test_mow_null_seq_int_min_cumu """
    sql """
        CREATE TABLE test_mow_null_seq_int_min_cumu (
            k INT NOT NULL,
            v VARCHAR(32),
            seq INT NULL
        )
        UNIQUE KEY(k)
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES (
            "replication_num" = "1",
            "enable_unique_key_merge_on_write" = "true",
            "function_column.sequence_col" = "seq",
            "disable_auto_compaction" = "true"
        );
    """

    sql """ INSERT INTO test_mow_null_seq_int_min_cumu VALUES (1, 'min_val', -2147483648), (2, 'neg_small', -2147483647), (3, 'init_null', NULL), (4, 'null_v1', NULL) """
    sql """ INSERT INTO test_mow_null_seq_int_min_cumu VALUES (1, 'null_loses', NULL), (2, 'null_loses', NULL), (3, 'min_wins', -2147483648), (4, 'null_v2', NULL) """
    sql """ INSERT INTO test_mow_null_seq_int_min_cumu VALUES (10, 'pad_10', 10) """
    sql """ INSERT INTO test_mow_null_seq_int_min_cumu VALUES (11, 'pad_11', 11) """
    sql """ INSERT INTO test_mow_null_seq_int_min_cumu VALUES (12, 'pad_12', 12) """
    sql """ INSERT INTO test_mow_null_seq_int_min_cumu VALUES (13, 'pad_13', 13) """
    sql """ INSERT INTO test_mow_null_seq_int_min_cumu VALUES (14, 'pad_14', 14) """

    order_qt_before_cumu """ SELECT k, v, seq FROM test_mow_null_seq_int_min_cumu """

    trigger_and_wait_compaction("test_mow_null_seq_int_min_cumu", "cumulative")

    order_qt_after_cumu """ SELECT k, v, seq FROM test_mow_null_seq_int_min_cumu """

    sql """ DROP TABLE IF EXISTS test_mow_null_seq_int_min_full """
    sql """
        CREATE TABLE test_mow_null_seq_int_min_full (
            k INT NOT NULL,
            v VARCHAR(32),
            seq INT NULL
        )
        UNIQUE KEY(k)
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES (
            "replication_num" = "1",
            "enable_unique_key_merge_on_write" = "true",
            "function_column.sequence_col" = "seq",
            "disable_auto_compaction" = "true"
        );
    """

    sql """ INSERT INTO test_mow_null_seq_int_min_full VALUES (1, 'min_val', -2147483648), (2, 'neg_small', -2147483647), (3, 'init_null', NULL), (4, 'null_v1', NULL) """
    sql """ INSERT INTO test_mow_null_seq_int_min_full VALUES (1, 'null_loses', NULL), (2, 'null_loses', NULL), (3, 'min_wins', -2147483648), (4, 'null_v2', NULL) """

    order_qt_before_full """ SELECT k, v, seq FROM test_mow_null_seq_int_min_full """

    trigger_and_wait_compaction("test_mow_null_seq_int_min_full", "full")

    order_qt_after_full """ SELECT k, v, seq FROM test_mow_null_seq_int_min_full """

    sql """ DROP TABLE IF EXISTS test_mow_null_seq_bigint_min """
    sql """
        CREATE TABLE test_mow_null_seq_bigint_min (
            k INT NOT NULL,
            v VARCHAR(32),
            seq BIGINT NULL
        )
        UNIQUE KEY(k)
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES (
            "replication_num" = "1",
            "enable_unique_key_merge_on_write" = "true",
            "function_column.sequence_col" = "seq",
            "disable_auto_compaction" = "true"
        );
    """

    sql """ INSERT INTO test_mow_null_seq_bigint_min VALUES (1, 'bigint_min', -9223372036854775808), (2, 'init_null', NULL) """
    sql """ INSERT INTO test_mow_null_seq_bigint_min VALUES (1, 'null_loses', NULL), (2, 'min_wins', -9223372036854775808) """

    order_qt_bigint_before """ SELECT k, v, seq FROM test_mow_null_seq_bigint_min """

    trigger_and_wait_compaction("test_mow_null_seq_bigint_min", "full")

    order_qt_bigint_after """ SELECT k, v, seq FROM test_mow_null_seq_bigint_min """
}
