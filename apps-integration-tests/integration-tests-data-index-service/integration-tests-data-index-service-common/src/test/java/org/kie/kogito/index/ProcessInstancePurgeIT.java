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

import org.junit.jupiter.api.Test;

import io.restassured.http.ContentType;

import static io.restassured.RestAssured.given;
import static org.awaitility.Awaitility.await;
import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.CoreMatchers.notNullValue;
import static org.hamcrest.CoreMatchers.nullValue;

public abstract class ProcessInstancePurgeIT extends AbstractProcessDataIndexIT {

    @Test
    public void testPurgeSingleProcessInstanceById() {
        String processInstanceId = createTestProcessInstance();

        await()
                .atMost(TIMEOUT)
                .untilAsserted(() -> given().spec(dataIndexSpec()).contentType(ContentType.JSON)
                        .body("{ \"query\" : \"{ProcessInstances(where: {id: {equal: \\\"" + processInstanceId + "\\\"}}) { id, state }}\" }")
                        .when().post("/graphql")
                        .then().statusCode(200)
                        .body("data.ProcessInstances.size()", is(1))
                        .body("data.ProcessInstances[0].state", is("COMPLETED")));

        given().spec(dataIndexSpec()).contentType(ContentType.JSON)
                .body("{ \"query\" : \"mutation { PurgeIds(id: \\\"" + processInstanceId + "\\\") }\" }")
                .when().post("/graphql")
                .then().statusCode(200)
                .body("data.PurgeIds", is(1))
                .body("errors", nullValue());

        await()
                .atMost(TIMEOUT)
                .untilAsserted(() -> given().spec(dataIndexSpec()).contentType(ContentType.JSON)
                        .body("{ \"query\" : \"{ProcessInstances(where: {id: {equal: \\\"" + processInstanceId + "\\\"}}) { id }}\" }")
                        .when().post("/graphql")
                        .then().statusCode(200)
                        .body("data.ProcessInstances.size()", is(0)));
    }

    @Test
    public void testPurgeMultipleProcessInstancesByIds() {
        String id1 = createTestProcessInstance();
        String id2 = createTestProcessInstance();
        String id3 = createTestProcessInstance();
        String id4 = createTestProcessInstance();
        String id5 = createTestProcessInstance();

        await()
                .atMost(TIMEOUT)
                .untilAsserted(() -> given().spec(dataIndexSpec()).contentType(ContentType.JSON)
                        .body("{ \"query\" : \"{ProcessInstances(where: {id: {in: [\\\"" + id1 + "\\\", \\\"" + id2 + "\\\", \\\"" + id3 + "\\\", \\\"" + id4 + "\\\", \\\"" + id5 + "\\\"]}}) { id, state }}\" }")
                        .when().post("/graphql")
                        .then().statusCode(200)
                        .body("data.ProcessInstances.size()", is(5)));

        given().spec(dataIndexSpec()).contentType(ContentType.JSON)
                .body("{ \"query\" : \"mutation { PurgeIds(ids: [\\\"" + id1 + "\\\", \\\"" + id2 + "\\\", \\\"" + id3 + "\\\"]) }\" }")
                .when().post("/graphql")
                .then().statusCode(200)
                .body("data.PurgeIds", is(3))
                .body("errors", nullValue());

        await()
                .atMost(TIMEOUT)
                .untilAsserted(() -> given().spec(dataIndexSpec()).contentType(ContentType.JSON)
                        .body("{ \"query\" : \"{ProcessInstances(where: {id: {in: [\\\"" + id1 + "\\\", \\\"" + id2 + "\\\", \\\"" + id3 + "\\\"]}}) { id }}\" }")
                        .when().post("/graphql")
                        .then().statusCode(200)
                        .body("data.ProcessInstances.size()", is(0)));

        await()
                .atMost(TIMEOUT)
                .untilAsserted(() -> given().spec(dataIndexSpec()).contentType(ContentType.JSON)
                        .body("{ \"query\" : \"{ProcessInstances(where: {id: {in: [\\\"" + id4 + "\\\", \\\"" + id5 + "\\\"]}}) { id }}\" }")
                        .when().post("/graphql")
                        .then().statusCode(200)
                        .body("data.ProcessInstances.size()", is(2)));

        given().spec(dataIndexSpec()).contentType(ContentType.JSON)
                .body("{ \"query\" : \"mutation { PurgeIds(ids: [\\\"" + id4 + "\\\", \\\"" + id5 + "\\\"]) }\" }")
                .when().post("/graphql")
                .then().statusCode(200);
    }

    @Test
    public void testPurgeWithEmptyIdsCollection() {
        given().spec(dataIndexSpec()).contentType(ContentType.JSON)
                .body("{ \"query\" : \"mutation { PurgeIds(ids: []) }\" }")
                .when().post("/graphql")
                .then().statusCode(200)
                .body("data.PurgeIds", is(0))
                .body("errors", nullValue());
    }

    @Test
    public void testPurgeNonExistentProcessInstance() {
        String nonExistentId = "non-existent-id-12345";

        given().spec(dataIndexSpec()).contentType(ContentType.JSON)
                .body("{ \"query\" : \"mutation { PurgeIds(id: \\\"" + nonExistentId + "\\\") }\" }")
                .when().post("/graphql")
                .then().statusCode(200)
                .body("data.PurgeIds", is(0))
                .body("errors", nullValue());
    }

    @Test
    public void testPurgeInstancesOlderThanDate() {
        String id1 = createTestProcessInstance();
        String id2 = createTestProcessInstance();
        String id3 = createTestProcessInstance();

        await()
                .atMost(TIMEOUT)
                .untilAsserted(() -> given().spec(dataIndexSpec()).contentType(ContentType.JSON)
                        .body("{ \"query\" : \"{ProcessInstances(where: {id: {in: [\\\"" + id1 + "\\\", \\\"" + id2 + "\\\", \\\"" + id3 + "\\\"]}}) { id, state }}\" }")
                        .when().post("/graphql")
                        .then().statusCode(200)
                        .body("data.ProcessInstances.size()", is(3)));

        OffsetDateTime futureDate = OffsetDateTime.now(ZoneOffset.UTC).plusDays(1);
        String futureDateStr = futureDate.format(DateTimeFormatter.ISO_OFFSET_DATE_TIME);

        given().spec(dataIndexSpec()).contentType(ContentType.JSON)
                .body("{ \"query\" : \"mutation { PurgeDate(date: \\\"" + futureDateStr + "\\\") }\" }")
                .when().post("/graphql")
                .then().statusCode(200)
                .body("data.PurgeDate", is(3))
                .body("errors", nullValue());

        await()
                .atMost(TIMEOUT)
                .untilAsserted(() -> given().spec(dataIndexSpec()).contentType(ContentType.JSON)
                        .body("{ \"query\" : \"{ProcessInstances(where: {id: {in: [\\\"" + id1 + "\\\", \\\"" + id2 + "\\\", \\\"" + id3 + "\\\"]}}) { id }}\" }")
                        .when().post("/graphql")
                        .then().statusCode(200)
                        .body("data.ProcessInstances.size()", is(0)));
    }

    @Test
    public void testPurgeWithFutureDate() {
        String id1 = createTestProcessInstance();
        String id2 = createTestProcessInstance();
        String id3 = createTestProcessInstance();

        await()
                .atMost(TIMEOUT)
                .untilAsserted(() -> given().spec(dataIndexSpec()).contentType(ContentType.JSON)
                        .body("{ \"query\" : \"{ProcessInstances(where: {id: {in: [\\\"" + id1 + "\\\", \\\"" + id2 + "\\\", \\\"" + id3 + "\\\"]}}) { id, state }}\" }")
                        .when().post("/graphql")
                        .then().statusCode(200)
                        .body("data.ProcessInstances.size()", is(3)));

        OffsetDateTime futureDate = OffsetDateTime.now(ZoneOffset.UTC).plusDays(7);
        String futureDateStr = futureDate.format(DateTimeFormatter.ISO_OFFSET_DATE_TIME);

        given().spec(dataIndexSpec()).contentType(ContentType.JSON)
                .body("{ \"query\" : \"mutation { PurgeDate(date: \\\"" + futureDateStr + "\\\") }\" }")
                .when().post("/graphql")
                .then().statusCode(200)
                .body("data.PurgeDate", is(3))
                .body("errors", nullValue());

        await()
                .atMost(TIMEOUT)
                .untilAsserted(() -> given().spec(dataIndexSpec()).contentType(ContentType.JSON)
                        .body("{ \"query\" : \"{ProcessInstances(where: {id: {in: [\\\"" + id1 + "\\\", \\\"" + id2 + "\\\", \\\"" + id3 + "\\\"]}}) { id }}\" }")
                        .when().post("/graphql")
                        .then().statusCode(200)
                        .body("data.ProcessInstances.size()", is(0)));
    }

    @Test
    public void testPurgeWithVeryOldDate() {
        String id1 = createTestProcessInstance();
        String id2 = createTestProcessInstance();
        String id3 = createTestProcessInstance();

        await()
                .atMost(TIMEOUT)
                .untilAsserted(() -> given().spec(dataIndexSpec()).contentType(ContentType.JSON)
                        .body("{ \"query\" : \"{ProcessInstances(where: {id: {in: [\\\"" + id1 + "\\\", \\\"" + id2 + "\\\", \\\"" + id3 + "\\\"]}}) { id, state }}\" }")
                        .when().post("/graphql")
                        .then().statusCode(200)
                        .body("data.ProcessInstances.size()", is(3)));

        String oldDate = "2020-01-01T00:00:00Z";

        given().spec(dataIndexSpec()).contentType(ContentType.JSON)
                .body("{ \"query\" : \"mutation { PurgeDate(date: \\\"" + oldDate + "\\\") }\" }")
                .when().post("/graphql")
                .then().statusCode(200)
                .body("data.PurgeDate", is(0))
                .body("errors", nullValue());

        await()
                .atMost(TIMEOUT)
                .untilAsserted(() -> given().spec(dataIndexSpec()).contentType(ContentType.JSON)
                        .body("{ \"query\" : \"{ProcessInstances(where: {id: {in: [\\\"" + id1 + "\\\", \\\"" + id2 + "\\\", \\\"" + id3 + "\\\"]}}) { id }}\" }")
                        .when().post("/graphql")
                        .then().statusCode(200)
                        .body("data.ProcessInstances.size()", is(3)));

        given().spec(dataIndexSpec()).contentType(ContentType.JSON)
                .body("{ \"query\" : \"mutation { PurgeIds(ids: [\\\"" + id1 + "\\\", \\\"" + id2 + "\\\", \\\"" + id3 + "\\\"]) }\" }")
                .when().post("/graphql")
                .then().statusCode(200);
    }

    @Test
    public void testPurgeDoesNotAffectActiveInstances() {
        String completedId1 = createTestProcessInstance();
        String completedId2 = createTestProcessInstance();

        String activeId = given()
                .contentType(ContentType.JSON)
                .body("{}")
                .when()
                .post("/nonStartEvent")
                .then()
                .statusCode(201)
                .body("id", notNullValue())
                .extract()
                .path("id");

        await()
                .atMost(TIMEOUT)
                .untilAsserted(() -> given().spec(dataIndexSpec()).contentType(ContentType.JSON)
                        .body("{ \"query\" : \"{ProcessInstances(where: {id: {in: [\\\"" + completedId1 + "\\\", \\\"" + completedId2 + "\\\", \\\"" + activeId + "\\\"]}}) { id, state }}\" }")
                        .when().post("/graphql")
                        .then().statusCode(200)
                        .body("data.ProcessInstances.size()", is(3)));

        OffsetDateTime futureDate = OffsetDateTime.now(ZoneOffset.UTC).plusDays(1);
        String futureDateStr = futureDate.format(DateTimeFormatter.ISO_OFFSET_DATE_TIME);

        given().spec(dataIndexSpec()).contentType(ContentType.JSON)
                .body("{ \"query\" : \"mutation { PurgeDate(date: \\\"" + futureDateStr + "\\\") }\" }")
                .when().post("/graphql")
                .then().statusCode(200)
                .body("data.PurgeDate", is(2))
                .body("errors", nullValue());

        await()
                .atMost(TIMEOUT)
                .untilAsserted(() -> given().spec(dataIndexSpec()).contentType(ContentType.JSON)
                        .body("{ \"query\" : \"{ProcessInstances(where: {id: {in: [\\\"" + completedId1 + "\\\", \\\"" + completedId2 + "\\\"]}}) { id }}\" }")
                        .when().post("/graphql")
                        .then().statusCode(200)
                        .body("data.ProcessInstances.size()", is(0)));

        await()
                .atMost(TIMEOUT)
                .untilAsserted(() -> given().spec(dataIndexSpec()).contentType(ContentType.JSON)
                        .body("{ \"query\" : \"{ProcessInstances(where: {id: {equal: \\\"" + activeId + "\\\"}}) { id, state }}\" }")
                        .when().post("/graphql")
                        .then().statusCode(200)
                        .body("data.ProcessInstances.size()", is(1))
                        .body("data.ProcessInstances[0].state", is("ACTIVE")));

        given().spec(dataIndexSpec()).contentType(ContentType.JSON)
                .body("{ \"query\" : \"mutation { ProcessInstanceAbort(id: \\\"" + activeId + "\\\") }\" }")
                .when().post("/graphql")
                .then().statusCode(200);

        await()
                .atMost(TIMEOUT)
                .untilAsserted(() -> given().spec(dataIndexSpec()).contentType(ContentType.JSON)
                        .body("{ \"query\" : \"{ProcessInstances(where: {id: {equal: \\\"" + activeId + "\\\"}}) { id, state }}\" }")
                        .when().post("/graphql")
                        .then().statusCode(200)
                        .body("data.ProcessInstances[0].state", is("ABORTED")));

        given().spec(dataIndexSpec()).contentType(ContentType.JSON)
                .body("{ \"query\" : \"mutation { PurgeIds(id: \\\"" + activeId + "\\\") }\" }")
                .when().post("/graphql")
                .then().statusCode(200);
    }
}