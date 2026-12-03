package org.kie.kogito.index.graphql;

import java.time.OffsetDateTime;
import java.util.function.Function;

@FunctionalInterface
public interface StringToDateConverter extends Function<String, OffsetDateTime> {

}
