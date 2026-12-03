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
package org.kie.kogito.index.graphql;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Date;
import java.util.HashSet;
import java.util.List;
import java.util.ListIterator;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.ServiceLoader.Provider;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;
import java.util.stream.Collectors;

import org.kie.kogito.index.CommonUtils;
import org.kie.kogito.index.api.KogitoRuntimeClient;
import org.kie.kogito.index.graphql.query.GraphQLQueryOrderByParser;
import org.kie.kogito.index.graphql.query.GraphQLQueryParser;
import org.kie.kogito.index.graphql.query.GraphQLQueryParserRegistry;
import org.kie.kogito.index.model.Job;
import org.kie.kogito.index.model.Node;
import org.kie.kogito.index.model.NodeInstance;
import org.kie.kogito.index.model.ProcessDefinition;
import org.kie.kogito.index.model.ProcessDefinitionKey;
import org.kie.kogito.index.model.ProcessInstance;
import org.kie.kogito.index.model.Timer;
import org.kie.kogito.index.model.URIInfo;
import org.kie.kogito.index.service.DataIndexServiceException;
import org.kie.kogito.index.storage.DataIndexStorageService;
import org.kie.kogito.internal.process.runtime.KogitoProcessInstance;
import org.kie.kogito.persistence.api.StorageFetcher;
import org.kie.kogito.persistence.api.StorageServiceCapability;
import org.kie.kogito.persistence.api.query.Query;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import graphql.execution.DataFetcherResult;
import graphql.schema.DataFetcher;
import graphql.schema.DataFetchingEnvironment;
import graphql.schema.GraphQLArgument;
import graphql.schema.GraphQLInputObjectType;
import graphql.schema.GraphQLInputType;
import graphql.schema.GraphQLNamedType;
import graphql.schema.GraphQLScalarType;
import graphql.schema.GraphQLSchema;
import graphql.schema.idl.TypeDefinitionRegistry;
import graphql.schema.idl.TypeRuntimeWiring.Builder;
import jakarta.annotation.PostConstruct;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;

import static java.lang.String.format;
import static java.util.Collections.singletonList;
import static org.kie.kogito.persistence.api.query.QueryFilterFactory.equalTo;

public abstract class AbstractGraphQLSchemaManager implements GraphQLSchemaManager {

    private static final String ID = "id";

    private static final String UNABLE_TO_FIND_ERROR_MSG = "Unable to find the instance with %s %s";

    private static final Logger LOGGER = LoggerFactory.getLogger(AbstractGraphQLSchemaManager.class);

    DataIndexStorageService cacheService;

    GraphQLScalarType dateTimeScalarType;

    KogitoRuntimeClient dataIndexApiExecutor;

    Collection<StringToDateConverter> converters;

    private static Set<StringToDateConverter> DEFAULT_CONVERTERS = Set.of(time -> ZonedDateTime.parse(time).toOffsetDateTime(), time -> OffsetDateTime.parse(time));

    @Inject
    public AbstractGraphQLSchemaManager(DataIndexStorageService cacheService, GraphQLScalarType dateTimeScalarType, KogitoRuntimeClient dataIndexApiExecutor,
            Instance<StringToDateConverter> converters) {
        this.cacheService = cacheService;
        this.dateTimeScalarType = dateTimeScalarType;
        this.dataIndexApiExecutor = dataIndexApiExecutor;
        if (converters == null || converters.isUnsatisfied()) {
            this.converters = DEFAULT_CONVERTERS;
        } else {
            this.converters = new HashSet<>();
            converters.forEach(this.converters::add);
            this.converters.addAll(DEFAULT_CONVERTERS);
        }
    }

    private GraphQLSchema schema;

    private Collection<GraphQLMutationsProvider> mutations;

    @PostConstruct
    public void setup() {
        mutations = ServiceLoader.load(GraphQLMutationsProvider.class).stream().map(Provider::get).collect(Collectors.toList());

        schema = createSchema();
        GraphQLQueryParserRegistry.get().registerParsers(
                (GraphQLInputObjectType) schema.getType("ProcessDefinitionArgument"),
                (GraphQLInputObjectType) schema.getType("ProcessInstanceArgument"),
                (GraphQLInputObjectType) schema.getType("JobArgument"));
    }

    protected final void loadAdditionalMutations(Builder builder) {
        Map<String, DataFetcher<CompletableFuture<?>>> mutationMap = mutations.stream().map(m -> m.mutations(this)).flatMap(map -> map.entrySet().stream())
                .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue, (v1, v2) -> v2));
        LOGGER.info("Custom mutations are {}", mutationMap);
        mutationMap.forEach(builder::dataFetcher);
    }

    protected final void loadAdditionalMutations(TypeDefinitionRegistry typeRegistry) {
        mutations.stream().map(GraphQLMutationsProvider::registry).forEach(typeRegistry::merge);
    }

    protected final void addCountQueries(TypeDefinitionRegistry typeRegistry) {
        if (supportsCount()) {
            typeRegistry.merge(loadSchemaDefinitionFile("graphql/count.schema.graphqls"));
        }
    }

    protected final void addJsonQueries(TypeDefinitionRegistry typeRegistry) {
        if (cacheService.capabilities().contains(StorageServiceCapability.JSON_QUERY)) {
            typeRegistry.merge(loadSchemaDefinitionFile("graphql/json.schema.graphqls"));
        }
    }

    protected final void addCountQueries(Builder builder) {
        if (supportsCount()) {
            builder.dataFetcher("CountProcessInstances", this::countProcessInstances);
            builder.dataFetcher("CountJobs", this::countJobs);
            builder.dataFetcher("CountProcessDefinitions", this::countProcessDefinitions);
        }
    }

    private boolean supportsCount() {
        return cacheService.capabilities().contains(StorageServiceCapability.COUNT);
    }

    protected TypeDefinitionRegistry loadSchemaDefinitionFile(String fileName) {
        return CommonUtils.loadSchemaDefinitionFile(fileName);
    }

    public abstract GraphQLSchema createSchema();

    public DataIndexStorageService getCacheService() {
        return cacheService;
    }

    public GraphQLScalarType getDateTimeScalarType() {
        return dateTimeScalarType;
    }

    public KogitoRuntimeClient getDataIndexApiExecutor() {
        return dataIndexApiExecutor;
    }

    public void setDataIndexApiExecutor(KogitoRuntimeClient dataIndexApiExecutor) {
        this.dataIndexApiExecutor = dataIndexApiExecutor;
    }

    public String getProcessDefinitionServiceUrl(DataFetchingEnvironment env) {
        ProcessDefinition source = env.getSource();
        if (source == null || source.getEndpoint() == null) {
            return null;
        }
        return URIInfo.buildURIInfo(source).truncatedURI().toString();
    }

    public String getProcessInstanceServiceUrl(DataFetchingEnvironment env) {
        ProcessInstance source = env.getSource();
        if (source == null || source.getEndpoint() == null) {
            return null;
        }
        return URIInfo.buildURIInfo(source).truncatedURI().toString();
    }

    public ProcessDefinition getProcessDefinition(DataFetchingEnvironment env) {
        ProcessInstance source = env.getSource();
        return cacheService.getProcessDefinitionStorage().get(new ProcessDefinitionKey(source.getProcessId(), source.getVersion()));
    }

    private static final String START_MESSAGE = "Workflow started at %s";
    private static final String FAILED_MESSAGE = "Workflow failed with error %s at %s";
    private static final String RETRIGGERED_MESSAGE = "Workflow retriggered at %s";
    private static final String WAITING_MESSAGE = "Workflow waiting at node %s since %s";
    private static final String COMPLETED_MESSAGE = "Workflow completed at %s";

    public List<String> getExecutionSummary(DataFetchingEnvironment env) {
        ProcessInstance pi = env.getSource();
        List<String> summary = new ArrayList<>();
        List<NodeInstance> nodes = pi.getNodes();
        nodes.sort((u, v) -> u.getEnter().compareTo(v.getEnter()));
        ListIterator<NodeInstance> iter = nodes.listIterator();
        summary.add(String.format(START_MESSAGE, pi.getStart()));
        while (iter.hasNext()) {
            NodeInstance item = iter.next();
            if (Boolean.TRUE.equals(item.isRetrigger())) {
                summary.add(String.format(RETRIGGERED_MESSAGE, item.getEnter()));
            }
            if (item.getErrorMessage() != null) {
                summary.add(String.format(FAILED_MESSAGE, item.getErrorMessage(), item.getEnter()));
            }
        }
        if (pi.getState() == KogitoProcessInstance.STATE_ACTIVE) {
            while (iter.hasPrevious()) {
                NodeInstance last = iter.previous();
                if (last.getName() != null && last.getExit() == null) {
                    summary.add(String.format(WAITING_MESSAGE, last.getName(), last.getEnter()));
                }
                break;
            }
        } else if (pi.getState() == KogitoProcessInstance.STATE_COMPLETED) {
            summary.add(String.format(COMPLETED_MESSAGE, pi.getEnd()));
        }
        return summary;
    }

    protected Collection<ProcessInstance> getChildProcessInstancesValues(DataFetchingEnvironment env) {
        ProcessInstance source = env.getSource();
        Query<ProcessInstance> query = cacheService.getProcessInstanceStorage().query();
        query.filter(singletonList(equalTo("parentProcessInstanceId", source.getId())));
        return query.execute();
    }

    protected ProcessInstance getParentProcessInstanceValue(DataFetchingEnvironment env) {
        ProcessInstance source = env.getSource();
        if (source.getParentProcessInstanceId() == null) {
            return null;
        }
        Query<ProcessInstance> query = cacheService.getProcessInstanceStorage().query();
        query.filter(singletonList(equalTo("id", source.getParentProcessInstanceId())));
        List<ProcessInstance> execute = query.execute();
        return !execute.isEmpty() ? execute.get(0) : null;
    }

    protected Collection<ProcessDefinition> getProcessDefinitionsValues(DataFetchingEnvironment env) {
        return executeAdvancedQueryForCache(cacheService.getProcessDefinitionStorage(), env);
    }

    protected DataFetcherResult<?> getProcessInstancesValues(DataFetchingEnvironment env) {
        Collection<ProcessInstance> processInstances = executeAdvancedQueryForCache(cacheService.getProcessInstanceStorage(), env);
        return DataFetcherResult.newResult()
                .data(processInstances)
                .localContext(processInstances)
                .build();
    }

    protected long countProcessInstances(DataFetchingEnvironment env) {
        return executeCount(cacheService.getProcessInstanceStorage(), env);
    }

    protected long countJobs(DataFetchingEnvironment env) {
        return executeCount(cacheService.getJobsStorage(), env);
    }

    protected long countProcessDefinitions(DataFetchingEnvironment env) {
        return executeCount(cacheService.getProcessDefinitionStorage(), env);
    }

    protected <K, T> List<T> executeAdvancedQueryForCache(StorageFetcher<K, T> cache, DataFetchingEnvironment env) {
        Query<T> query = buildQuery(cache, env);
        query.sort(new GraphQLQueryOrderByParser().apply(env));
        Map<String, Integer> pagination = env.getArgument("pagination");
        if (pagination != null) {
            Integer limit = pagination.get("limit");
            if (limit != null) {
                query.limit(limit);
            }
            Integer offset = pagination.get("offset");
            if (offset != null) {
                query.offset(offset);
            }
        }
        return query.execute();
    }

    protected <K, T> long executeCount(StorageFetcher<K, T> cache, DataFetchingEnvironment env) {
        return buildQuery(cache, env).count();
    }

    private <K, T> Query<T> buildQuery(StorageFetcher<K, T> cache, DataFetchingEnvironment env) {
        assert cache != null;
        Query<T> query = cache.query();
        GraphQLArgument arg = env.getFieldDefinition().getArgument("where");
        if (arg != null) {
            GraphQLInputType inputType = arg.getType();
            if (inputType instanceof GraphQLNamedType) {
                GraphQLQueryParser parser = GraphQLQueryParserRegistry.get().getParser(((GraphQLNamedType) inputType).getName());
                if (parser != null) {
                    query.filter(parser.apply(env.getArgument("where")));
                }
            }
        }
        return query;
    }

    protected Collection<Job> getJobsValues(DataFetchingEnvironment env) {
        return executeAdvancedQueryForCache(getCacheService().getJobsStorage(), env);
    }

    public CompletableFuture<String> getProcessInstanceDiagram(DataFetchingEnvironment env) {
        ProcessInstance processInstance = env.getSource();
        return dataIndexApiExecutor.getProcessInstanceDiagram(processInstance);
    }

    public CompletableFuture<String> getProcessInstanceSource(DataFetchingEnvironment env) {
        ProcessInstance pi = env.getSource();
        ProcessDefinition pd = cacheService.getProcessDefinitionStorage().get(new ProcessDefinitionKey(pi.getProcessId(), pi.getVersion()));
        if (pd == null) {
            return dataIndexApiExecutor.getProcessDefinitionSourceFileContent(pd);
        } else {
            return getProcessDefinitionSource(pd);
        }
    }

    public CompletableFuture<List<Timer>> getProcessInstanceTimers(DataFetchingEnvironment env) {
        ProcessInstance processInstance = env.getSource();

        // Skipping Getting the timers from the runtime if process instance isn't in Active state
        if (processInstance.getState() != org.kie.kogito.process.ProcessInstance.STATE_ACTIVE) {
            return CompletableFuture.completedFuture(Collections.emptyList());
        }
        return dataIndexApiExecutor.getProcessInstanceTimers(processInstance);
    }

    public CompletableFuture<List<Node>> getProcessInstanceNodes(DataFetchingEnvironment env) {
        ProcessInstance pi = env.getSource();
        ProcessDefinition pd = cacheService.getProcessDefinitionStorage().get(new ProcessDefinitionKey(pi.getProcessId(), pi.getVersion()));
        if (pd == null) {
            return dataIndexApiExecutor.getProcessDefinitionNodes(pd);
        } else {
            return getProcessDefinitionNodes(pd);
        }
    }

    public CompletableFuture<String> getProcessDefinitionSource(ProcessDefinition pd) {
        if (pd == null) {
            return CompletableFuture.completedFuture(null);
        } else if (pd.getSource() == null) {
            return dataIndexApiExecutor.getProcessDefinitionSourceFileContent(pd);
        } else {
            return CompletableFuture.completedFuture(pd.getSource());
        }
    }

    public CompletableFuture<List<Node>> getProcessDefinitionNodes(ProcessDefinition pd) {
        if (pd == null) {
            return CompletableFuture.completedFuture(null);
        } else if (pd.getNodes() == null || pd.getNodes().isEmpty()) {
            return dataIndexApiExecutor.getProcessDefinitionNodes(pd);
        } else {
            return CompletableFuture.completedFuture(pd.getNodes());
        }
    }

    @Override
    public GraphQLSchema getGraphQLSchema() {
        return schema;
    }

    @Override
    public void transform(Consumer<GraphQLSchema.Builder> builder) {
        schema = schema.transform(builder);
    }

    public CompletableFuture<String> abortProcessInstance(DataFetchingEnvironment env) {
        String id = env.getArgument("id");
        ProcessInstance processInstance = getCacheService().getProcessInstanceStorage().get(id);
        if (processInstance != null) {
            return getDataIndexApiExecutor().abortProcessInstance(processInstance);
        }
        return CompletableFuture.failedFuture(new DataIndexServiceException(format(UNABLE_TO_FIND_ERROR_MSG, ID, id)));
    }

    public CompletableFuture<String> retryProcessInstance(DataFetchingEnvironment env) {
        String id = env.getArgument("id");
        ProcessInstance processInstance = getCacheService().getProcessInstanceStorage().get(id);
        if (processInstance != null) {
            return getDataIndexApiExecutor().retryProcessInstance(processInstance);
        }
        return CompletableFuture.failedFuture(new DataIndexServiceException(format(UNABLE_TO_FIND_ERROR_MSG, ID, id)));
    }

    public CompletableFuture<String> skipProcessInstance(DataFetchingEnvironment env) {
        String id = env.getArgument("id");
        ProcessInstance processInstance = getCacheService().getProcessInstanceStorage().get(id);
        if (processInstance != null) {
            return getDataIndexApiExecutor().skipProcessInstance(processInstance);
        }
        return CompletableFuture.failedFuture(new DataIndexServiceException(format(UNABLE_TO_FIND_ERROR_MSG, ID, id)));
    }

    public CompletableFuture<String> updateProcessInstanceVariables(DataFetchingEnvironment env) {
        String id = env.getArgument("id");
        ProcessInstance processInstance = getCacheService().getProcessInstanceStorage().get(id);
        if (processInstance != null) {
            return getDataIndexApiExecutor().updateProcessInstanceVariables(processInstance,
                    env.getArgument("variables"));

        }
        return CompletableFuture.failedFuture(new DataIndexServiceException(format(UNABLE_TO_FIND_ERROR_MSG, ID, id)));
    }

    public CompletableFuture<String> triggerNodeInstance(DataFetchingEnvironment env) {
        String id = env.getArgument("id");
        ProcessInstance processInstance = getCacheService().getProcessInstanceStorage().get(id);
        if (processInstance != null) {
            return getDataIndexApiExecutor().triggerNodeInstance(
                    processInstance,
                    env.getArgument("nodeId"));
        }
        return CompletableFuture.failedFuture(new DataIndexServiceException(format(UNABLE_TO_FIND_ERROR_MSG, ID, id)));
    }

    public CompletableFuture<String> retriggerNodeInstance(DataFetchingEnvironment env) {
        String id = env.getArgument("id");
        ProcessInstance processInstance = getCacheService().getProcessInstanceStorage().get(id);
        if (processInstance != null) {
            return getDataIndexApiExecutor().retriggerNodeInstance(
                    processInstance,
                    env.getArgument("nodeInstanceId"));
        }
        return CompletableFuture.failedFuture(new DataIndexServiceException(format(UNABLE_TO_FIND_ERROR_MSG, ID, id)));
    }

    public CompletableFuture<String> cancelNodeInstance(DataFetchingEnvironment env) {
        String id = env.getArgument("id");
        ProcessInstance processInstance = getCacheService().getProcessInstanceStorage().get(id);
        if (processInstance != null) {
            return getDataIndexApiExecutor().cancelNodeInstance(
                    processInstance,
                    env.getArgument("nodeInstanceId"));
        }
        return CompletableFuture.failedFuture(new DataIndexServiceException(format(UNABLE_TO_FIND_ERROR_MSG, ID, id)));
    }

    public CompletableFuture<String> cancelJob(DataFetchingEnvironment env) {
        String id = env.getArgument("id");
        Job job = getCacheService().getJobsStorage().get(id);
        if (job != null) {
            return getDataIndexApiExecutor().cancelJob(job);
        }
        return CompletableFuture.failedFuture(new DataIndexServiceException(format(UNABLE_TO_FIND_ERROR_MSG, ID, id)));
    }

    public CompletableFuture<String> rescheduleJob(DataFetchingEnvironment env) {
        String id = env.getArgument("id");
        Job job = getCacheService().getJobsStorage().get(id);
        if (job != null) {
            return getDataIndexApiExecutor().rescheduleJob(job, env.getArgument("data"));
        }
        return CompletableFuture.failedFuture(new DataIndexServiceException(format(UNABLE_TO_FIND_ERROR_MSG, ID, id)));
    }

    public CompletableFuture<String> rescheduleNodeInstanceSla(DataFetchingEnvironment env) {
        String id = env.getArgument("processInstanceId");
        ProcessInstance processInstance = getCacheService().getProcessInstanceStorage().get(id);
        if (processInstance != null) {
            return getDataIndexApiExecutor().rescheduleNodeInstanceSla(
                    processInstance,
                    env.getArgument("nodeInstanceId"),
                    env.getArgument("expirationTime"));
        }
        return CompletableFuture.failedFuture(new DataIndexServiceException(format(UNABLE_TO_FIND_ERROR_MSG, ID, id)));
    }

    public CompletableFuture<String> rescheduleProcessInstanceSla(DataFetchingEnvironment env) {
        String id = env.getArgument("id");
        ProcessInstance processInstance = getCacheService().getProcessInstanceStorage().get(id);
        if (processInstance != null) {
            return getDataIndexApiExecutor().rescheduleProcessInstanceSla(
                    processInstance,
                    env.getArgument("expirationTime"));
        }
        return CompletableFuture.failedFuture(new DataIndexServiceException(format(UNABLE_TO_FIND_ERROR_MSG, ID, id)));
    }

    public CompletableFuture<Integer> purgeIds(DataFetchingEnvironment env) {
        Collection<String> ids = env.getArgument("ids");
        if (ids == null) {
            String id = env.getArgument("id");
            if (id != null) {
                ids = List.of(id);
            }
        }

        return ids != null ? CompletableFuture.completedFuture(getCacheService().getProcessInstanceStorage().deleteByIds(ids))
                : CompletableFuture.failedFuture(new DataIndexServiceException("purge id mutation requires one these arguments: 'id' or 'ids'. None of them was provided"));
    }

    public CompletableFuture<Integer> purgeDate(DataFetchingEnvironment env) {
        try {
            return CompletableFuture.completedFuture(getCacheService().getProcessInstanceStorage().deleteOlderThan(from(env.getArgument("date"))));
        } catch (DataIndexServiceException ex) {
            return CompletableFuture.failedFuture(ex);
        }
    }

    public OffsetDateTime from(Object obj) {
        if (obj instanceof OffsetDateTime time) {
            return time;
        } else if (obj instanceof ZonedDateTime time) {
            return time.toOffsetDateTime();
        } else if (obj instanceof Date time) {
            return toOffset(time.toInstant());
        } else if (obj instanceof Instant time) {
            return toOffset(time);
        } else if (obj instanceof Number time) {
            return toOffset(Instant.ofEpochMilli(time.longValue()));
        } else if (obj instanceof CharSequence time) {
            return toOffset(time.toString());
        }
        throw new DataIndexServiceException("Unsupported date value " + obj + " It should be a java date object , a date convertable string or a number holding millis from 1970");

    }

    private static OffsetDateTime toOffset(Instant instant) {
        return instant.atOffset(ZoneOffset.UTC);
    }

    private OffsetDateTime toOffset(String time) {
        DataIndexServiceException resultEx = new DataIndexServiceException("Unable to parse date from string " + time);
        for (StringToDateConverter converter : converters) {
            try {
                return converter.apply(time);
            } catch (Exception ex) {
                resultEx.addSuppressed(ex);
            }
        }

        throw resultEx;
    }
}
