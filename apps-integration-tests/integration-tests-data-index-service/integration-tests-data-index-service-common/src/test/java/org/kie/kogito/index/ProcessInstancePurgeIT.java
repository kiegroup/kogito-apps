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
package org.kie.kogito.index;

import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.UUID;

import org.junit.jupiter.api.Test;

import io.restassured.http.ContentType;
import io.restassured.response.ValidatableResponse;

import static io.restassured.RestAssured.given;
import static org.awaitility.Awaitility.await;
import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.CoreMatchers.notNullValue;
import static org.hamcrest.CoreMatchers.nullValue;
import static org.hamcrest.MatcherAssert.assertThat;

public abstract class ProcessInstancePurgeIT extends AbstractDataIndexITSupport {

    @Test
    public void testPurgeSingleProcessInstanceById() {
        String processInstanceId = createTestProcessInstance();
        waitForProcessInstancesCompleted(processInstanceId);

        executeGraphQLMutation("mutation { PurgeIds(ids: \\\"" + processInstanceId + "\\\") }")
                .body("data.PurgeIds", is(1));
        waitForProcessInstancesDeleted(processInstanceId);
        executePurgeByIdsExpecting(0, processInstanceId);
    }

    @Test
    public void testPurgeMultipleProcessInstancesByIds() {
        String id1 = createTestProcessInstance();
        String id2 = createTestProcessInstance();
        String id3 = createTestProcessInstance();
        String id4 = createTestProcessInstance();
        String id5 = createTestProcessInstance();

        waitForProcessInstancesCompleted(id1, id2, id3, id4, id5);

        executePurgeByIds(id1, id2, id3);
        waitForProcessInstancesDeleted(id1, id2, id3);

        await()
                .atMost(TIMEOUT)
                .untilAsserted(() -> assertProcessInstancesCount(2, id4, id5));

        executePurgeByIds(id4, id5);
        waitForProcessInstancesDeleted(id4, id5);
    }

    @Test
    public void testPurgeWithEmptyIdsCollection() {
        executeGraphQLMutation("mutation { PurgeIds(ids: []) }")
                .body("data.PurgeIds", is(0));
    }

    @Test
    public void testPurgeNonExistentProcessInstance() {
        String nonExistentId = "non-existent-id-12345";
        String idsQuery = buildIdsInQuery(nonExistentId);

        executeGraphQLMutation("mutation { PurgeIds(ids: [\\\"" + idsQuery + "\\\"]) }")
                .body("data.PurgeIds", is(0));
    }

    @Test
    public void testPurgeInstancesOlderThanDate() {
        String id1 = createTestProcessInstance();
        String id2 = createTestProcessInstance();
        String id3 = createTestProcessInstance();

        waitForProcessInstancesCompleted(id1, id2, id3);

        OffsetDateTime futureDate = OffsetDateTime.now(ZoneOffset.UTC).plusDays(1);
        String futureDateStr = formatDate(futureDate);

        int purgedCount = executePurgeByDate(futureDateStr);
        assertThat(purgedCount, is(3));

        waitForProcessInstancesDeleted(id1, id2, id3);
    }

    @Test
    public void testPurgeWithFutureDate() {
        String id1 = createTestProcessInstance();
        String id2 = createTestProcessInstance();
        String id3 = createTestProcessInstance();

        waitForProcessInstancesCompleted(id1, id2, id3);

        OffsetDateTime futureDate = OffsetDateTime.now(ZoneOffset.UTC).plusDays(7);
        String futureDateStr = formatDate(futureDate);

        int purgedCount = executePurgeByDate(futureDateStr);
        assertThat(purgedCount, is(3));

        waitForProcessInstancesDeleted(id1, id2, id3);
    }

    @Test
    public void testPurgeWithVeryOldDate() {
        String id1 = createTestProcessInstance();
        String id2 = createTestProcessInstance();
        String id3 = createTestProcessInstance();

        waitForProcessInstancesCompleted(id1, id2, id3);

        String oldDate = "2020-01-01T00:00:00Z";

        int purgedCount = executePurgeByDate(oldDate);
        assertThat(purgedCount, is(0));

        await()
                .atMost(TIMEOUT)
                .untilAsserted(() -> assertProcessInstancesCount(3, id1, id2, id3));

        executePurgeByIds(id1, id2, id3);
        waitForProcessInstancesDeleted(id1, id2, id3);
    }

    @Test
    public void testPurgeDoesNotAffectActiveInstances() {
        String completedId1 = createTestProcessInstance();
        String completedId2 = createTestProcessInstance();

        String activeId = createActiveProcessInstance();

        waitForProcessInstancesCompleted(completedId1, completedId2);
        waitForProcessInstanceState(activeId, "ACTIVE");

        OffsetDateTime futureDate = OffsetDateTime.now(ZoneOffset.UTC).plusDays(1);
        String futureDateStr = formatDate(futureDate);

        int purgedCount = executePurgeByDate(futureDateStr);
        assertThat(purgedCount, is(2));

        waitForProcessInstancesDeleted(completedId1, completedId2);

        waitForProcessInstanceState(activeId, "ACTIVE");

        abortProcessInstance(activeId);
        executePurgeByIds(activeId);
        waitForProcessInstancesDeleted(activeId);
    }

    @Test
    public void testPurgeActiveInstanceByIdNotAllowed() {
        String activeId = createActiveProcessInstance();

        waitForProcessInstanceState(activeId, "ACTIVE");

        executePurgeByIdsExpecting(0, activeId);
        waitForProcessInstanceState(activeId, "ACTIVE");

        abortProcessInstance(activeId);
        executePurgeByIds(activeId);
        waitForProcessInstancesDeleted(activeId);
    }

    @Test
    public void testPurgeDateOnlyDeletesInstancesBeforeDate() {
        String oldId1 = createTestProcessInstance();
        String oldId2 = createTestProcessInstance();

        waitForProcessInstancesCompleted(oldId1, oldId2);

        OffsetDateTime cutoffDate = OffsetDateTime.now(ZoneOffset.UTC);

        String newId1 = createTestProcessInstance();
        String newId2 = createTestProcessInstance();

        waitForProcessInstancesCompleted(newId1, newId2);

        String cutoffDateStr = formatDate(cutoffDate);

        int purgedCount = executePurgeByDate(cutoffDateStr);
        assertThat(purgedCount, is(2));

        waitForProcessInstancesDeleted(oldId1, oldId2);

        await()
                .atMost(TIMEOUT)
                .untilAsserted(() -> assertProcessInstancesCount(2, newId1, newId2));

        executePurgeByIds(newId1, newId2);
        waitForProcessInstancesDeleted(newId1, newId2);
    }

    @Test
    public void testPurgeMixedInstanceStatesAndUnknownIds() {
        String completedId = createTestProcessInstance();
        String activeId = createActiveProcessInstance();
        String abortedId = createActiveProcessInstance();
        String unknownId = UUID.randomUUID().toString();

        waitForProcessInstancesCompleted(completedId);
        waitForProcessInstanceState(activeId, "ACTIVE");
        waitForProcessInstanceState(abortedId, "ACTIVE");
        abortProcessInstance(abortedId);

        executePurgeByIdsExpecting(2, completedId, activeId, abortedId, unknownId, completedId);
        waitForProcessInstancesDeleted(completedId, abortedId, unknownId);
        waitForProcessInstanceState(activeId, "ACTIVE");
        executePurgeByIdsExpecting(0, completedId, abortedId);

        abortProcessInstance(activeId);
        executePurgeByIds(activeId);
        waitForProcessInstancesDeleted(activeId);
    }

    @Test
    public void testPurgeAbortedInstanceByDate() {
        String abortedId = createActiveProcessInstance();
        waitForProcessInstanceState(abortedId, "ACTIVE");
        abortProcessInstance(abortedId);

        String cutoff = formatDate(OffsetDateTime.now(ZoneOffset.UTC).plusDays(1));
        assertThat(executePurgeByDate(cutoff), is(1));
        waitForProcessInstancesDeleted(abortedId);
        assertThat(executePurgeByDate(cutoff), is(0));
    }

    @Test
    public void testPurgeProcessWithNodesByIds() {
        String processInstanceId = createTestProcessInstance();
        waitForProcessInstancesCompleted(processInstanceId);
        waitForProcessInstanceNodes(processInstanceId);

        executePurgeByIds(processInstanceId);
        waitForProcessInstancesDeleted(processInstanceId);
    }

    @Test
    public void testPurgeProcessWithNodesByDate() {
        String processInstanceId = createTestProcessInstance();
        waitForProcessInstancesCompleted(processInstanceId);
        waitForProcessInstanceNodes(processInstanceId);

        assertThat(executePurgeByDate(formatDate(OffsetDateTime.now(ZoneOffset.UTC).plusDays(1))), is(1));
        waitForProcessInstancesDeleted(processInstanceId);
    }

    private void waitForProcessInstanceNodes(String processInstanceId) {
        await()
                .atMost(TIMEOUT)
                .untilAsserted(() -> executeGraphQLQuery("{ProcessInstances(where: {id: {equal: \\\"" + processInstanceId + "\\\"}}) { id, nodes { id, name } }}")
                        .body("data.ProcessInstances.size()", is(1))
                        .body("data.ProcessInstances[0].nodes.size()", is(3)));
    }

    private String createActiveProcessInstance() {
        return given()
                .contentType(ContentType.JSON)
                .body("{}")
                .when()
                .post("/nonStartEvent")
                .then()
                .statusCode(201)
                .body("id", notNullValue())
                .extract()
                .path("id");
    }

    private void abortProcessInstance(String activeId) {
        executeGraphQLMutation("mutation { ProcessInstanceAbort(id: \\\"" + activeId + "\\\") }");
        waitForProcessInstanceState(activeId, "ABORTED");
    }

    private String buildIdsInQuery(String... ids) {
        return String.join("\\\", \\\"", ids);
    }

    private ValidatableResponse executeGraphQLQuery(String query) {
        return given().spec(dataIndexSpec())
                .contentType(ContentType.JSON)
                .body("{ \"query\" : \"" + query + "\" }")
                .when().post("/graphql")
                .then()
                .statusCode(200)
                .body("errors", nullValue());
    }

    private ValidatableResponse executeGraphQLMutation(String mutation) {
        return executeGraphQLQuery(mutation);
    }

    private void waitForProcessInstancesCompleted(String... ids) {
        await()
                .atMost(TIMEOUT)
                .untilAsserted(() -> {
                    String idsQuery = buildIdsInQuery(ids);
                    executeGraphQLQuery("{ProcessInstances(where: {id: {in: [\\\"" + idsQuery + "\\\"]}}) { id, state, end }}")
                            .body("data.ProcessInstances.size()", is(ids.length))
                            .body("data.ProcessInstances.findAll { it.state == 'COMPLETED' && it.end != null }.size()", is(ids.length));
                });
    }

    private void assertProcessInstancesCount(int expectedCount, String... ids) {
        String idsQuery = buildIdsInQuery(ids);
        executeGraphQLQuery("{ProcessInstances(where: {id: {in: [\\\"" + idsQuery + "\\\"]}}) { id }}")
                .body("data.ProcessInstances.size()", is(expectedCount));
    }

    private void waitForProcessInstancesDeleted(String... ids) {
        await()
                .atMost(TIMEOUT)
                .untilAsserted(() -> assertProcessInstancesCount(0, ids));
    }

    private void assertProcessInstanceState(String id, String expectedState) {
        ValidatableResponse response = executeGraphQLQuery("{ProcessInstances(where: {id: {equal: \\\"" + id + "\\\"}}) { id, state, end }}")
                .body("data.ProcessInstances.size()", is(1))
                .body("data.ProcessInstances[0].state", is(expectedState));
        if ("ACTIVE".equals(expectedState)) {
            response.body("data.ProcessInstances[0].end", nullValue());
        } else if ("ABORTED".equals(expectedState)) {
            response.body("data.ProcessInstances[0].end", notNullValue());
        }
    }

    private void waitForProcessInstanceState(String id, String expectedState) {
        await()
                .atMost(TIMEOUT)
                .untilAsserted(() -> assertProcessInstanceState(id, expectedState));
    }

    private void executePurgeByIds(String... ids) {
        executePurgeByIdsExpecting(ids.length, ids);
    }

    private void executePurgeByIdsExpecting(int expectedCount, String... ids) {
        String idsQuery = buildIdsInQuery(ids);
        executeGraphQLMutation("mutation { PurgeIds(ids: [\\\"" + idsQuery + "\\\"]) }")
                .body("data.PurgeIds", is(expectedCount));
    }

    private int executePurgeByDate(String dateStr) {
        return executeGraphQLMutation("mutation { PurgeDate(date: \\\"" + dateStr + "\\\") }")
                .extract()
                .path("data.PurgeDate");
    }

    private String formatDate(OffsetDateTime date) {
        return date.format(DateTimeFormatter.ISO_OFFSET_DATE_TIME);
    }
}
