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

package org.apache.doris.tablefunction;

import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.authorization.DataMaskSpec;
import org.apache.doris.authorization.RowFilterSpec;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.OlapChangelogTableWrapper;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.catalog.TableIf.TableType;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.mysql.privilege.AccessControllerManager;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.qe.ConnectContext;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.Arrays;
import java.util.Collections;

public class TableChangelogFunctionAuthTest {

    @Test
    public void testCheckAuthRequiresSelectPrivilege() throws Exception {
        Env env = Mockito.mock(Env.class);
        ConnectContext context = Mockito.mock(ConnectContext.class);
        AccessControllerManager accessManager = Mockito.mock(AccessControllerManager.class);
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
        Database database = Mockito.mock(Database.class);
        OlapTable table = Mockito.mock(OlapTable.class);
        UserIdentity user = UserIdentity.createAnalyzedUserIdentWithIp("readonly_user", "%");

        Mockito.when(env.getAccessManager()).thenReturn(accessManager);
        Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
        Mockito.when(catalog.getDbOrMetaException("test_db")).thenReturn(database);
        Mockito.when(database.getFullName()).thenReturn("test_db");
        Mockito.when(database.getTableOrMetaException("test_table", TableType.OLAP)).thenReturn(table);
        Mockito.when(table.getName()).thenReturn("test_table");
        Mockito.when(table.hasChangelog()).thenReturn(true);
        Mockito.when(table.getBaseSchema(true)).thenReturn(ImmutableList.of(
                new Column("k", PrimitiveType.INT),
                new Column("v", PrimitiveType.VARCHAR)));
        Mockito.when(context.getCurrentUserIdentity()).thenReturn(user);
        Mockito.when(accessManager.checkTblPriv(context, InternalCatalog.INTERNAL_CATALOG_NAME,
                "test_db", "test_table", PrivPredicate.SELECT)).thenReturn(false);

        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class);
                MockedConstruction<OlapChangelogTableWrapper> ignored =
                        Mockito.mockConstruction(OlapChangelogTableWrapper.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);

            TableChangelogFunction function = new TableChangelogFunction(ImmutableMap.of(
                    "db", "test_db", "table", "test_table"));
            Mockito.verifyNoInteractions(accessManager);

            AnalysisException exception = Assertions.assertThrows(AnalysisException.class,
                    () -> function.checkAuth(context));
            Assertions.assertTrue(exception.getMessage().contains("Access denied"));
            Mockito.verify(accessManager).checkTblPriv(context, InternalCatalog.INTERNAL_CATALOG_NAME,
                    "test_db", "test_table", PrivPredicate.SELECT);

            Mockito.when(accessManager.checkTblPriv(context, InternalCatalog.INTERNAL_CATALOG_NAME,
                    "test_db", "test_table", PrivPredicate.SELECT)).thenReturn(true);
            Mockito.when(accessManager.evalRowFilterPolicies(user, InternalCatalog.INTERNAL_CATALOG_NAME,
                    "test_db", "test_table")).thenReturn(Collections.emptyList());
            Mockito.when(accessManager.evalDataMaskPolicies(Mockito.eq(user),
                    Mockito.eq(InternalCatalog.INTERNAL_CATALOG_NAME),
                    Mockito.eq("test_db"), Mockito.eq("test_table"),
                    Mockito.eq(ImmutableSet.of("k", "v")))).thenReturn(Collections.emptyMap());
            Assertions.assertDoesNotThrow(() -> function.checkAuth(context));
        }
    }

    @Test
    public void testCheckAuthRefusesRowPolicyAndDataMask() throws Exception {
        Env env = Mockito.mock(Env.class);
        ConnectContext context = Mockito.mock(ConnectContext.class);
        AccessControllerManager accessManager = Mockito.mock(AccessControllerManager.class);
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
        Database database = Mockito.mock(Database.class);
        OlapTable table = Mockito.mock(OlapTable.class);
        UserIdentity user = UserIdentity.createAnalyzedUserIdentWithIp("readonly_user", "%");

        Mockito.when(env.getAccessManager()).thenReturn(accessManager);
        Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
        Mockito.when(catalog.getDbOrMetaException("TEST_DB")).thenReturn(database);
        Mockito.when(database.getFullName()).thenReturn("test_db");
        Mockito.when(database.getTableOrMetaException("TEST_TABLE", TableType.OLAP)).thenReturn(table);
        Mockito.when(table.getName()).thenReturn("test_table");
        Mockito.when(table.hasChangelog()).thenReturn(true);
        Mockito.when(table.getBaseSchema(true)).thenReturn(ImmutableList.of(
                new Column("k", PrimitiveType.INT),
                new Column("grp", PrimitiveType.VARCHAR),
                new Column("secret", PrimitiveType.VARCHAR)));
        Mockito.when(context.getCurrentUserIdentity()).thenReturn(user);
        Mockito.when(accessManager.checkTblPriv(context, InternalCatalog.INTERNAL_CATALOG_NAME,
                "test_db", "test_table", PrivPredicate.SELECT)).thenReturn(true);

        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class);
                MockedConstruction<OlapChangelogTableWrapper> ignored =
                        Mockito.mockConstruction(OlapChangelogTableWrapper.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);

            TableChangelogFunction function = new TableChangelogFunction(ImmutableMap.of(
                    "db", "TEST_DB", "table", "TEST_TABLE"));

            Mockito.when(accessManager.evalRowFilterPolicies(user, InternalCatalog.INTERNAL_CATALOG_NAME,
                    "test_db", "test_table")).thenReturn(
                    Collections.singletonList(RowFilterSpec.restrictive("rp_cl_test", "grp = 'A'")));
            AnalysisException rowPolicyEx = Assertions.assertThrows(AnalysisException.class,
                    () -> function.checkAuth(context));
            Assertions.assertEquals(
                    "changelog() is not supported on table 'test_db.test_table'"
                            + " while row policies apply to it for the current user",
                    rowPolicyEx.getMessage());

            Mockito.when(accessManager.evalRowFilterPolicies(user, InternalCatalog.INTERNAL_CATALOG_NAME,
                    "test_db", "test_table")).thenReturn(Collections.emptyList());
            Mockito.when(accessManager.evalDataMaskPolicies(Mockito.eq(user),
                    Mockito.eq(InternalCatalog.INTERNAL_CATALOG_NAME),
                    Mockito.eq("test_db"), Mockito.eq("test_table"),
                    Mockito.eq(ImmutableSet.of("k", "grp", "secret")))).thenReturn(
                    ImmutableMap.of("secret", new DataMaskSpec("mask_secret", "NULL")));
            AnalysisException maskEx = Assertions.assertThrows(AnalysisException.class,
                    () -> function.checkAuth(context));
            Assertions.assertEquals(
                    "changelog() is not supported on table 'test_db.test_table'"
                            + " while data masking policies apply to it for the current user",
                    maskEx.getMessage());
        }
    }

    @Test
    public void testCheckAuthAllowsSystemUsersRegardlessOfPolicies() throws Exception {
        Env env = Mockito.mock(Env.class);
        ConnectContext context = Mockito.mock(ConnectContext.class);
        AccessControllerManager accessManager = Mockito.mock(AccessControllerManager.class);
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
        Database database = Mockito.mock(Database.class);
        OlapTable table = Mockito.mock(OlapTable.class);

        Mockito.when(env.getAccessManager()).thenReturn(accessManager);
        Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
        Mockito.when(catalog.getDbOrMetaException("test_db")).thenReturn(database);
        Mockito.when(database.getFullName()).thenReturn("test_db");
        Mockito.when(database.getTableOrMetaException("test_table", TableType.OLAP)).thenReturn(table);
        Mockito.when(table.getName()).thenReturn("test_table");
        Mockito.when(table.hasChangelog()).thenReturn(true);
        Mockito.when(accessManager.checkTblPriv(context, InternalCatalog.INTERNAL_CATALOG_NAME,
                "test_db", "test_table", PrivPredicate.SELECT)).thenReturn(true);

        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class);
                MockedConstruction<OlapChangelogTableWrapper> ignored =
                        Mockito.mockConstruction(OlapChangelogTableWrapper.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);

            TableChangelogFunction function = new TableChangelogFunction(ImmutableMap.of(
                    "db", "test_db", "table", "test_table"));

            for (UserIdentity systemUser : Arrays.asList(UserIdentity.ROOT, UserIdentity.ADMIN)) {
                Mockito.when(context.getCurrentUserIdentity()).thenReturn(systemUser);
                Assertions.assertDoesNotThrow(() -> function.checkAuth(context));
            }
            Mockito.verify(accessManager, Mockito.never()).evalRowFilterPolicies(Mockito.any(),
                    Mockito.any(), Mockito.any(), Mockito.any());
            Mockito.verify(accessManager, Mockito.never()).evalDataMaskPolicies(Mockito.any(),
                    Mockito.any(), Mockito.any(), Mockito.any(), Mockito.anySet());
        }
    }
}
