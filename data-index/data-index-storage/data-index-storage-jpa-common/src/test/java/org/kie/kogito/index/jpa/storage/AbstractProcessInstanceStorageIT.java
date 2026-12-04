/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.kie.kogito.index.jpa.storage;

import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.kie.kogito.event.process.ProcessInstanceNodeEventBody;
import org.kie.kogito.index.jpa.model.ProcessInstanceEntity;
import org.kie.kogito.index.model.ProcessInstance;
import org.kie.kogito.index.model.ProcessInstanceState;
import org.kie.kogito.index.test.TestUtils;

import jakarta.persistence.EntityManager;
import jakarta.transaction.Transactional;

public abstract class AbstractProcessInstanceStorageIT {
    private static final String PROCESS_ID = "travels";
    private static final String TRAVELER_NAME = "John";
    private static final String TRAVELER_LAST_NAME = "Doe";

    ProcessInstanceEntityStorage storage;

    private final EntityManager entityManager;

    public AbstractProcessInstanceStorageIT(ProcessInstanceEntityStorage storage, EntityManager entityManager) {
        this.storage = storage;
        this.entityManager = entityManager;
    }

    @Test
    @Transactional
    public void testProcessInstanceStateEvent() {
        String processInstanceId = createNewProcessInstance();

        ProcessInstance processInstance = storage.get(processInstanceId);
        Assertions.assertThat(processInstance)
                .isNotNull()
                .hasFieldOrPropertyWithValue("id", processInstanceId)
                .hasFieldOrPropertyWithValue("processId", PROCESS_ID)
                .hasFieldOrPropertyWithValue("state", ProcessInstanceState.ACTIVE.ordinal())
                .hasFieldOrPropertyWithValue("rootProcessInstanceId", null)
                .hasFieldOrPropertyWithValue("rootProcessId", null)
                .hasFieldOrPropertyWithValue("variables", null);

        storage.indexState(TestUtils.createProcessInstanceEvent(processInstanceId, PROCESS_ID, null, null, ProcessInstanceState.COMPLETED.ordinal()));

        processInstance = storage.get(processInstanceId);
        Assertions.assertThat(processInstance)
                .isNotNull()
                .hasFieldOrPropertyWithValue("id", processInstanceId)
                .hasFieldOrPropertyWithValue("processId", PROCESS_ID)
                .hasFieldOrPropertyWithValue("state", ProcessInstanceState.COMPLETED.ordinal())
                .hasFieldOrPropertyWithValue("rootProcessInstanceId", null)
                .hasFieldOrPropertyWithValue("rootProcessId", null)
                .hasFieldOrPropertyWithValue("variables", null);
    }

    @Test
    @Transactional
    public void testProcessInstanceErrorEvent() {
        String processInstanceId = createNewProcessInstance();

        ProcessInstance processInstance = storage.get(processInstanceId);

        Assertions.assertThat(processInstance.getError())
                .isNull();

        String nodeDefinitionId = UUID.randomUUID().toString();
        storage.indexError(TestUtils.createProcessInstanceErrorDataEvent(processInstanceId, PROCESS_ID, TRAVELER_NAME, "This is really wrong", nodeDefinitionId, UUID.randomUUID().toString()));

        processInstance = storage.get(processInstanceId);

        Assertions.assertThat(processInstance.getError())
                .isNotNull()
                .hasFieldOrPropertyWithValue("nodeDefinitionId", nodeDefinitionId)
                .hasFieldOrPropertyWithValue("message", "This is really wrong");
    }

    @Test
    @Transactional
    public void testProcessInstanceNodeEvent() {
        String processInstanceId = createNewProcessInstance();

        ProcessInstance processInstance = storage.get(processInstanceId);

        Assertions.assertThat(processInstance.getNodes())
                .isEmpty();

        String nodeDefinitionId = UUID.randomUUID().toString();
        String nodeInstanceId = UUID.randomUUID().toString();

        storage.indexNode(TestUtils.createProcessInstanceNodeDataEvent(processInstanceId, PROCESS_ID, nodeDefinitionId, nodeInstanceId, "nodeName", "BoundaryEventNode",
                ProcessInstanceNodeEventBody.EVENT_TYPE_ENTER));

        processInstance = storage.get(processInstanceId);

        Assertions.assertThat(processInstance.getNodes())
                .hasSize(1);

        Assertions.assertThat(processInstance.getNodes().get(0))
                .hasNoNullFieldsOrPropertiesExcept("exit", "slaDueDate", "errorMessage", "retrigger", "cancelType", "inputArgs", "outputArgs")
                .hasFieldOrPropertyWithValue("name", "nodeName")
                .hasFieldOrPropertyWithValue("type", "BoundaryEventNode")
                .hasFieldOrPropertyWithValue("definitionId", nodeDefinitionId)
                .hasFieldOrPropertyWithValue("nodeId", nodeDefinitionId)
                .hasFieldOrPropertyWithValue("id", nodeInstanceId);

        storage.indexNode(TestUtils.createProcessInstanceNodeDataEvent(processInstanceId, PROCESS_ID, nodeDefinitionId, nodeInstanceId, "nodeName", "BoundaryEventNode",
                ProcessInstanceNodeEventBody.EVENT_TYPE_EXIT));

        processInstance = storage.get(processInstanceId);

        Assertions.assertThat(processInstance.getNodes())
                .hasSize(1);

        Assertions.assertThat(processInstance.getNodes().get(0))
                .hasNoNullFieldsOrPropertiesExcept("slaDueDate", "errorMessage", "retrigger", "cancelType", "inputArgs", "outputArgs")
                .hasFieldOrPropertyWithValue("name", "nodeName")
                .hasFieldOrPropertyWithValue("type", "BoundaryEventNode")
                .hasFieldOrPropertyWithValue("definitionId", nodeDefinitionId)
                .hasFieldOrPropertyWithValue("nodeId", nodeDefinitionId)
                .hasFieldOrPropertyWithValue("id", nodeInstanceId);
    }

    @Test
    @Transactional
    public void testProcessInstanceVariableEvent() {
        String processInstanceId = createNewProcessInstance();

        ProcessInstance processInstance = storage.get(processInstanceId);

        Assertions.assertThat(processInstance.getVariables())
                .isNull();

        storage.indexVariable(TestUtils.createProcessInstanceVariableEvent(processInstanceId, PROCESS_ID, TRAVELER_NAME, TRAVELER_LAST_NAME));

        processInstance = storage.get(processInstanceId);

        Assertions.assertThatObject(processInstance.getVariables())
                .isNotNull()
                .extracting(jsonNodes -> jsonNodes.at("/traveller/firstName").asText(), jsonNodes -> jsonNodes.at("/traveller/lastName").asText())
                .contains(TRAVELER_NAME, TRAVELER_LAST_NAME);
    }

    @Test
    @Transactional
    public void testPurgeByIdsPreservesNonTerminalStatesAndRemovesAssociatedRecords() {
        ZonedDateTime end = ZonedDateTime.parse("2000-01-01T00:00:00Z");
        String completed = createPurgeFixture(ProcessInstanceState.COMPLETED, end);
        String aborted = createPurgeFixture(ProcessInstanceState.ABORTED, end);
        List<String> protectedIds = List.of(
                createPurgeFixture(ProcessInstanceState.PENDING, null),
                createPurgeFixture(ProcessInstanceState.ACTIVE, null),
                createPurgeFixture(ProcessInstanceState.SUSPENDED, null),
                createPurgeFixture(ProcessInstanceState.ERROR, null));
        String completedNode = addMilestoneNode(completed);
        String abortedNode = addMilestoneNode(aborted);
        String protectedNode = addMilestoneNode(protectedIds.get(1));

        entityManager.flush();
        entityManager.clear();
        assertAssociatedRecords(completedNode, 1);
        assertAssociatedRecords(abortedNode, 1);
        assertAssociatedRecords(protectedNode, 1);

        List<String> ids = new ArrayList<>(protectedIds);
        ids.addAll(List.of(completed, aborted, completed, UUID.randomUUID().toString()));
        Assertions.assertThat(storage.deleteByIds(ids)).isEqualTo(2);
        entityManager.clear();

        Assertions.assertThat(storage.get(completed)).isNull();
        Assertions.assertThat(storage.get(aborted)).isNull();
        protectedIds.forEach(id -> Assertions.assertThat(storage.get(id)).isNotNull());
        assertAssociatedRecords(completedNode, 0);
        assertAssociatedRecords(abortedNode, 0);
        assertAssociatedRecords(protectedNode, 1);
        Assertions.assertThat(storage.deleteByIds(ids)).isZero();
    }

    @Test
    @Transactional
    public void testPurgeByDateUsesStrictCutoffAndRemovesAssociatedRecords() {
        OffsetDateTime date = OffsetDateTime.parse("2000-01-01T00:00:00Z");
        ZonedDateTime cutoff = date.toZonedDateTime();
        String completed = createPurgeFixture(ProcessInstanceState.COMPLETED, cutoff.minusSeconds(1));
        String aborted = createPurgeFixture(ProcessInstanceState.ABORTED, cutoff.minusSeconds(1));
        String equal = createPurgeFixture(ProcessInstanceState.COMPLETED, cutoff);
        String newer = createPurgeFixture(ProcessInstanceState.ABORTED, cutoff.plusSeconds(1));
        String active = createPurgeFixture(ProcessInstanceState.ACTIVE, null);
        String error = createPurgeFixture(ProcessInstanceState.ERROR, null);
        String pending = createPurgeFixture(ProcessInstanceState.PENDING, null);
        String suspended = createPurgeFixture(ProcessInstanceState.SUSPENDED, null);
        String completedNode = addMilestoneNode(completed);
        String abortedNode = addMilestoneNode(aborted);
        String equalNode = addMilestoneNode(equal);

        entityManager.flush();
        entityManager.clear();
        assertAssociatedRecords(completedNode, 1);
        assertAssociatedRecords(abortedNode, 1);
        assertAssociatedRecords(equalNode, 1);

        Assertions.assertThat(storage.deleteOlderThan(date.withOffsetSameInstant(ZoneOffset.ofHours(2)).toZonedDateTime())).isEqualTo(2);
        entityManager.clear();

        Assertions.assertThat(storage.get(completed)).isNull();
        Assertions.assertThat(storage.get(aborted)).isNull();
        List.of(equal, newer, active, error, pending, suspended).forEach(id -> Assertions.assertThat(storage.get(id)).isNotNull());
        assertAssociatedRecords(completedNode, 0);
        assertAssociatedRecords(abortedNode, 0);
        assertAssociatedRecords(equalNode, 1);
        Assertions.assertThat(storage.deleteOlderThan(cutoff)).isZero();
    }

    private String createPurgeFixture(ProcessInstanceState state, ZonedDateTime end) {
        String id = createNewProcessInstance();
        ProcessInstanceEntity entity = entityManager.find(ProcessInstanceEntity.class, id);
        entity.setState(state.ordinal());
        entity.setEnd(end == null ? null : end);
        return id;
    }

    private String addMilestoneNode(String processInstanceId) {
        String nodeId = UUID.randomUUID().toString();
        storage.indexNode(TestUtils.createProcessInstanceNodeDataEvent(processInstanceId, PROCESS_ID, UUID.randomUUID().toString(), nodeId,
                "milestone", "MilestoneNode", ProcessInstanceNodeEventBody.EVENT_TYPE_ENTER));
        return nodeId;
    }

    private void assertAssociatedRecords(String nodeId, long expectedCount) {
        // Query by record ID, not through the parent, so orphaned rows cannot be hidden by a join.
        Assertions.assertThat(entityManager.createQuery("SELECT COUNT(n.id) FROM nodes n WHERE n.id = :id", Long.class)
                .setParameter("id", nodeId).getSingleResult()).isEqualTo(expectedCount);
        Assertions.assertThat(entityManager.createQuery("SELECT COUNT(m.id) FROM milestones m WHERE m.id = :id", Long.class)
                .setParameter("id", nodeId).getSingleResult()).isEqualTo(expectedCount);
    }

    private String createNewProcessInstance() {
        String processInstanceId = UUID.randomUUID().toString();

        Assertions.assertThat(storage.get(processInstanceId))
                .isNull();

        storage.indexState(TestUtils.createProcessInstanceEvent(processInstanceId, PROCESS_ID, null, null, ProcessInstanceState.ACTIVE.ordinal()));

        ProcessInstance processInstance = storage.get(processInstanceId);
        Assertions.assertThat(processInstance)
                .isNotNull()
                .hasFieldOrPropertyWithValue("id", processInstanceId)
                .hasFieldOrPropertyWithValue("processId", PROCESS_ID)
                .hasFieldOrPropertyWithValue("state", ProcessInstanceState.ACTIVE.ordinal())
                .hasFieldOrPropertyWithValue("rootProcessInstanceId", null)
                .hasFieldOrPropertyWithValue("rootProcessId", null)
                .hasFieldOrPropertyWithValue("variables", null);

        return processInstanceId;
    }

}
