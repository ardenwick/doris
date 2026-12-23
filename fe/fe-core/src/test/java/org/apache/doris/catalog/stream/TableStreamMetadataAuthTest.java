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

package org.apache.doris.catalog.stream;

import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.cloud.proto.Cloud;
import org.apache.doris.cloud.rpc.MetaServiceProxy;
import org.apache.doris.common.Config;
import org.apache.doris.common.FeConstants;
import org.apache.doris.tablefunction.MetadataGenerator;
import org.apache.doris.thrift.TFetchSchemaTableDataRequest;
import org.apache.doris.thrift.TFetchSchemaTableDataResult;
import org.apache.doris.thrift.TSchemaTableName;
import org.apache.doris.thrift.TSchemaTableRequestParams;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.utframe.TestWithFeService;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.Set;
import java.util.stream.Collectors;

public class TableStreamMetadataAuthTest extends TestWithFeService {

    @Override
    protected void runBeforeAll() throws Exception {
        FeConstants.runningUnitTest = true;
        Config.allow_replica_on_same_host = true;
        Config.enable_table_stream = true;
        Config.enable_feature_changelog = true;
        createDatabase("test_stream_auth");
        connectContext.setDatabase("test_stream_auth");
        createTable("create table test_stream_auth.src (k1 int, k2 int) "
                + "unique key(k1) partition by range(k1) "
                + "(partition p1 values less than (100)) "
                + "distributed by hash(k1) buckets 1 properties("
                + "'replication_num'='1','changelog.enable'='true',"
                + "'changelog.need_historical_value'='true')");
        createTable("create stream test_stream_auth.s_allowed "
                + "on table test_stream_auth.src "
                + "properties('show_initial_rows'='true')");
        createTable("create stream test_stream_auth.s_private "
                + "on table test_stream_auth.src "
                + "properties('show_initial_rows'='true')");
        executeSql("CREATE USER 'stream_auth_reader'@'%' IDENTIFIED BY 'test_pwd'");
    }

    @Test
    public void testStreamMetadataPrivilegeFiltering() throws Exception {
        UserIdentity reader = new UserIdentity("stream_auth_reader", "%");
        reader.setIsAnalyzed();

        Database db = (Database) Env.getCurrentInternalCatalog()
                .getDbOrMetaException("test_stream_auth");
        OlapTableStream allowedStream = (OlapTableStream) db.getTableOrMetaException("s_allowed");

        // Stage 1: no grants -> 0 visible streams
        assertVisibleStreams(reader, Set.of(), allowedStream.getId());

        // Stage 2: base table grant only -> still 0 visible streams
        executeSql("GRANT SELECT_PRIV ON test_stream_auth.src TO 'stream_auth_reader'@'%'");
        assertVisibleStreams(reader, Set.of(), allowedStream.getId());

        // Stage 3: grant on s_allowed only -> only s_allowed visible
        executeSql("GRANT SELECT_PRIV ON test_stream_auth.s_allowed TO 'stream_auth_reader'@'%'");
        assertVisibleStreams(reader, Set.of("s_allowed"), allowedStream.getId());

        // Stage 4: revoke on s_allowed -> back to 0 visible streams
        executeSql("REVOKE SELECT_PRIV ON test_stream_auth.s_allowed FROM 'stream_auth_reader'@'%'");
        assertVisibleStreams(reader, Set.of(), allowedStream.getId());
    }

    private void assertVisibleStreams(UserIdentity user, Set<String> expectedStreams, long allowedStreamId)
            throws Exception {
        TSchemaTableRequestParams tableStreamsParams = new TSchemaTableRequestParams();
        tableStreamsParams.setCurrentUserIdent(user.toThrift());
        TFetchSchemaTableDataResult tableStreamsResult = MetadataGenerator.getSchemaTableData(
                new TFetchSchemaTableDataRequest()
                        .setSchemaTableName(TSchemaTableName.TABLE_STREAMS)
                        .setSchemaTableParams(tableStreamsParams));
        Assertions.assertEquals(TStatusCode.OK, tableStreamsResult.getStatus().getStatusCode());
        Set<String> tableStreamNames = tableStreamsResult.getDataBatch().stream()
                .filter(row -> "test_stream_auth".equals(row.getColumnValue().get(0).getStringVal()))
                .map(row -> row.getColumnValue().get(1).getStringVal())
                .collect(Collectors.toSet());
        Assertions.assertEquals(expectedStreams, tableStreamNames);

        // Local mode consumption
        TSchemaTableRequestParams consumptionParams = new TSchemaTableRequestParams();
        consumptionParams.setCurrentUserIdent(user.toThrift());
        TFetchSchemaTableDataResult localConsumptionResult = MetadataGenerator.getSchemaTableData(
                new TFetchSchemaTableDataRequest()
                        .setSchemaTableName(TSchemaTableName.TABLE_STREAM_CONSUMPTION)
                        .setSchemaTableParams(consumptionParams));
        Assertions.assertEquals(TStatusCode.OK, localConsumptionResult.getStatus().getStatusCode());
        Set<String> localConsumptionNames = localConsumptionResult.getDataBatch().stream()
                .filter(row -> "test_stream_auth".equals(row.getColumnValue().get(0).getStringVal()))
                .map(row -> row.getColumnValue().get(1).getStringVal())
                .collect(Collectors.toSet());
        Assertions.assertEquals(expectedStreams, localConsumptionNames);

        // Cloud mode consumption
        String previousCloudUniqueId = Config.cloud_unique_id;
        String previousMetaServiceEndpoint = Config.meta_service_endpoint;
        Config.cloud_unique_id = "cloud_table_stream_ut";
        Config.meta_service_endpoint = "127.0.0.1:20121";
        MetaServiceProxy proxy = Mockito.mock(MetaServiceProxy.class);
        try (MockedStatic<MetaServiceProxy> mockedProxy = Mockito.mockStatic(MetaServiceProxy.class)) {
            mockedProxy.when(MetaServiceProxy::getInstance).thenReturn(proxy);
            Mockito.when(proxy.getTableStreamOffset(Mockito.any())).thenAnswer(invocation -> {
                Cloud.GetTableStreamOffsetRequest request = invocation.getArgument(0);
                Assertions.assertEquals(1, request.getBindingsCount());
                Assertions.assertEquals(allowedStreamId, request.getBindings(0).getIdentity().getStreamId());
                Cloud.TableStreamReadBindingResultPB.Builder bindingResult =
                        Cloud.TableStreamReadBindingResultPB.newBuilder()
                                .setIdentity(request.getBindings(0).getIdentity());
                request.getBindings(0).getPartitionIdsList().forEach(partitionId ->
                        bindingResult.addPartitionStates(Cloud.TableStreamPartitionReadStatePB.newBuilder()
                                .setPartitionId(partitionId)
                                .setOffsetState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_UNKNOWN)
                                .setEndTso(200)
                                .setVisibleVersion(1)));
                return Cloud.GetTableStreamOffsetResponse.newBuilder()
                        .setStatus(Cloud.MetaServiceResponseStatus.newBuilder()
                                .setCode(Cloud.MetaServiceCode.OK))
                        .addBindings(bindingResult)
                        .build();
            });

            TFetchSchemaTableDataResult cloudConsumptionResult = MetadataGenerator.getSchemaTableData(
                    new TFetchSchemaTableDataRequest()
                            .setSchemaTableName(TSchemaTableName.TABLE_STREAM_CONSUMPTION)
                            .setSchemaTableParams(consumptionParams));
            Assertions.assertEquals(TStatusCode.OK, cloudConsumptionResult.getStatus().getStatusCode());
            Set<String> cloudConsumptionNames = cloudConsumptionResult.getDataBatch().stream()
                    .filter(row -> "test_stream_auth".equals(row.getColumnValue().get(0).getStringVal()))
                    .map(row -> row.getColumnValue().get(1).getStringVal())
                    .collect(Collectors.toSet());
            Assertions.assertEquals(expectedStreams, cloudConsumptionNames);
            if (expectedStreams.isEmpty()) {
                Mockito.verify(proxy, Mockito.never()).getTableStreamOffset(Mockito.any());
            } else {
                Mockito.verify(proxy, Mockito.times(1)).getTableStreamOffset(Mockito.any());
            }
        } finally {
            Config.cloud_unique_id = previousCloudUniqueId;
            Config.meta_service_endpoint = previousMetaServiceEndpoint;
        }
    }
}
