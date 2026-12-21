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

suite("test_olap_table_stream_inverted_index", "nonConcurrent") {
    sql "DROP STREAM IF EXISTS stream_inv_plain"
    sql "DROP TABLE IF EXISTS tbl_inv_plain_sink"
    sql "DROP TABLE IF EXISTS tbl_inv_plain"
    sql """
        CREATE TABLE tbl_inv_plain (
            id INT NOT NULL,
            k INT,
            v INT,
            code VARCHAR(64),
            INDEX idx_code (code) USING INVERTED
        ) UNIQUE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES (
            "replication_num" = "1",
            "enable_unique_key_merge_on_write" = "true",
            "changelog.enable" = "true",
            "changelog.need_historical_value" = "true"
        )
    """
    sql """
        CREATE TABLE tbl_inv_plain_sink (
            id INT NOT NULL
        ) DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    sql """
        INSERT INTO tbl_inv_plain VALUES
            (1, 1, 10, 'C-01'),
            (2, 1, 20, 'C-02'),
            (3, 2, 30, 'C-01')
    """
    sql "SYNC"

    sql """
        CREATE STREAM stream_inv_plain ON TABLE tbl_inv_plain
        PROPERTIES ('show_initial_rows' = 'true')
    """
    order_qt_plain_eq """
        SELECT id, k, v FROM stream_inv_plain WHERE code = 'C-01' ORDER BY id
    """
    order_qt_plain_in """
        SELECT id, k, v FROM stream_inv_plain WHERE code IN ('C-01', 'C-03') ORDER BY id
    """
    order_qt_plain_agg """
        SELECT k, SUM(v) FROM stream_inv_plain WHERE code = 'C-01' GROUP BY k ORDER BY k
    """

    sql "INSERT INTO tbl_inv_plain_sink SELECT id FROM stream_inv_plain"
    sql "INSERT INTO tbl_inv_plain VALUES (4, 2, 40, 'C-01'), (5, 3, 50, 'C-02')"
    sql "SYNC"
    order_qt_plain_delta_eq """
        SELECT id, k, v FROM stream_inv_plain WHERE code = 'C-01' ORDER BY id
    """

    sql "DROP STREAM IF EXISTS stream_inv_match"
    sql "DROP TABLE IF EXISTS tbl_inv_match_sink"
    sql "DROP TABLE IF EXISTS tbl_inv_match"
    sql """
        CREATE TABLE tbl_inv_match (
            id INT NOT NULL,
            zh_msg VARCHAR(256),
            en_cs VARCHAR(256),
            v INT,
            INDEX idx_zh (zh_msg) USING INVERTED PROPERTIES("parser" = "chinese", "parser_mode" = "fine_grained"),
            INDEX idx_encs (en_cs) USING INVERTED PROPERTIES("parser" = "english", "lower_case" = "false")
        ) UNIQUE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES (
            "replication_num" = "1",
            "enable_unique_key_merge_on_write" = "true",
            "changelog.enable" = "true",
            "changelog.need_historical_value" = "true"
        )
    """
    sql """
        CREATE TABLE tbl_inv_match_sink (
            id INT NOT NULL
        ) DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    sql """
        INSERT INTO tbl_inv_match VALUES
            (1, '中华人民共和国北京市海淀区', 'Hello World', 10),
            (2, '上海市浦东新区', 'hello world', 20),
            (3, '北京市朝阳区', 'HELLO WORLD', 30)
    """
    sql "SYNC"

    sql """
        CREATE STREAM stream_inv_match ON TABLE tbl_inv_match
        PROPERTIES ('show_initial_rows' = 'true')
    """
    order_qt_match_init_zh """
        SELECT id, zh_msg, v FROM stream_inv_match WHERE zh_msg MATCH_ANY '北京' ORDER BY id
    """
    order_qt_match_init_encs """
        SELECT id, en_cs, v FROM stream_inv_match WHERE en_cs MATCH_ANY 'Hello' ORDER BY id
    """

    sql "INSERT INTO tbl_inv_match_sink SELECT id FROM stream_inv_match"
    sql """
        INSERT INTO tbl_inv_match VALUES
            (4, '北京市西城区', 'Hello Again', 40),
            (5, '广州市天河区', 'hello again', 50)
    """
    sql "UPDATE tbl_inv_match SET zh_msg = '深圳市', en_cs = 'hello world' WHERE id = 1"
    sql "UPDATE tbl_inv_match SET zh_msg = '北京市东城区', en_cs = 'Hello Back' WHERE id = 2"
    sql "DELETE FROM tbl_inv_match WHERE id = 3"
    sql "SYNC"

    order_qt_match_delta_zh """
        SELECT id, zh_msg, v FROM stream_inv_match WHERE zh_msg MATCH_ANY '北京' ORDER BY id, zh_msg
    """
    order_qt_match_delta_encs """
        SELECT id, en_cs, v FROM stream_inv_match WHERE en_cs MATCH_ANY 'Hello' ORDER BY id, en_cs
    """
}
