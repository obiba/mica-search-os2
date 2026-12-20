/*
 * Copyright (c) 2026 OBiBa. All rights reserved.
 *
 * This program and the accompanying materials
 * are made available under the terms of the GNU Public License v3.0.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */

package org.obiba.es.mica;

import org.opensearch.client.opensearch.OpenSearchClient;
import org.opensearch.client.opensearch._types.FieldSort;
import org.opensearch.client.opensearch._types.SortOptions;
import org.opensearch.client.opensearch._types.aggregations.Aggregation;
import org.opensearch.client.opensearch._types.aggregations.GlobalAggregation;
import org.opensearch.client.opensearch._types.aggregations.TermsAggregation;
import org.opensearch.client.opensearch._types.query_dsl.*;
import org.opensearch.client.opensearch.core.CountResponse;
import org.opensearch.client.opensearch.core.SearchResponse;
import org.opensearch.client.opensearch.core.search.SourceConfig;
import org.opensearch.client.opensearch.core.search.SourceFilter;
import org.opensearch.client.opensearch.core.search.TrackHits;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.common.base.Joiner;
import com.google.common.base.Splitter;
import com.google.common.base.Strings;
import com.google.common.base.Suppliers;
import com.google.common.collect.Lists;
import org.opensearch.client.opensearch._types.FieldValue;
import org.opensearch.client.opensearch._types.OpenSearchException;
import org.obiba.es.mica.query.AndQuery;
import org.obiba.es.mica.query.RQLJoinQuery;
import org.obiba.es.mica.query.RQLQuery;
import org.obiba.es.mica.results.ESResponseCountResults;
import org.obiba.es.mica.results.ESResponseDocumentResults;
import org.obiba.es.mica.support.AggregationParser;
import org.obiba.es.mica.support.ESHitSourceMapHelper;
import org.obiba.mica.spi.search.QueryScope;
import org.obiba.mica.spi.search.Searcher;
import org.obiba.mica.spi.search.support.EmptyQuery;
import org.obiba.mica.spi.search.support.JoinQuery;
import org.obiba.mica.spi.search.support.Query;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.io.InputStream;
import java.util.*;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static org.obiba.mica.spi.search.QueryScope.AGGREGATION;
import static org.obiba.mica.spi.search.QueryScope.DETAIL;

public class ESSearcher implements Searcher {

  private static final Logger log = LoggerFactory.getLogger(Searcher.class);

  private final ESSearchEngineService esSearchService;

  private final AggregationParser aggregationParser = new AggregationParser();

  private final ObjectMapper objectMapper;

  ESSearcher(ESSearchEngineService esSearchService) {
    this(esSearchService, 250 * 1024 * 1024);
  }

  ESSearcher(ESSearchEngineService esSearchService, int bufferLimitBytes) {
    this.esSearchService = esSearchService;
    objectMapper = esSearchService.getObjectMapper();
  }

  @Override
  public JoinQuery makeJoinQuery(String rql) {
    log.debug("makeJoinQuery: {}", rql);
    RQLJoinQuery joinQuery = new RQLJoinQuery(esSearchService.getConfigurationProvider(), esSearchService.getIndexer());
    joinQuery.initialize(rql);
    return joinQuery;
  }

  @Override
  public Query makeQuery(String rql) {
    log.debug("makeQuery: {}", rql);
    if (Strings.isNullOrEmpty(rql))
      return new EmptyQuery();
    return new RQLQuery(rql);
  }

  @Override
  public Query andQuery(Query... queries) {
    return new AndQuery(queries);
  }

  @Override
  public DocumentResults query(String indexName, String type, Query query, QueryScope scope,
      List<String> mandatorySourceFields, Properties aggregationProperties, @Nullable IdFilter idFilter)
      throws IOException {

    return esSearchService.withPluginClassLoader(() -> {
      org.opensearch.client.opensearch._types.query_dsl.Query filter = idFilter == null ? null
          : getIdQueryBuilder(idFilter);

      org.opensearch.client.opensearch._types.query_dsl.Query queryBuilder = query.isEmpty() || !query.hasQueryBuilder()
          ? new MatchAllQuery.Builder().build()._toQuery()
          : ((OSQuery) query).getQueryBuilder();

      org.opensearch.client.opensearch._types.query_dsl.Query theQuery = filter == null ? queryBuilder
          : BoolQuery.of(q -> q.must(queryBuilder, filter))._toQuery();

      List<String> sourceFields = getSourceFields(query, mandatorySourceFields);

      log.debug("Request /{}/{}", indexName, type);
      if (log.isTraceEnabled())
        log.trace("Request /{}/{}: {}", indexName, type, theQuery._get().toString());

      TrackHits trackHits = new TrackHits.Builder().enabled(true).build();
      Aggregation globalAggregation = new GlobalAggregation.Builder().build()._toAggregation();
      SourceConfig.Builder sourceConfigBuilder = new SourceConfig.Builder();

      if (AGGREGATION == scope) {
        sourceConfigBuilder.fetch(false);
      } else if (sourceFields != null) {
        if (sourceFields.isEmpty())
          sourceConfigBuilder.fetch(false);
        else
          sourceConfigBuilder.filter(SourceFilter.of(s -> s.includes(sourceFields)));
      }

      List<SortOptions> sortOptions = new ArrayList<>();

      if (!query.isEmpty()) {
        sortOptions.addAll(toSortOptions(((OSQuery) query).getSortBuilders(), sortableFields(indexName, type)));
      } else {
        sortOptions.add(new SortOptions.Builder()
            .score(score -> score.order(org.opensearch.client.opensearch._types.SortOrder.Desc)).build());
      }

      Map<String, Aggregation> aggregations = new HashMap<>();
      aggregations.put(AGG_TOTAL_COUNT, globalAggregation);

      Map<String, Properties> subAggregationProperties = query.getAggregationBuckets().stream()
          .collect(Collectors.toMap(b -> b, b -> aggregationProperties));
      aggregationParser.setLocales(esSearchService.getConfigurationProvider().getLocales());
      Map<String, Aggregation> parsedAggregationsFromProperties = aggregationParser.getAggregations(aggregationProperties,
          subAggregationProperties);
      aggregations.putAll(parsedAggregationsFromProperties);

      org.opensearch.client.opensearch._types.query_dsl.Query esQuery = theQuery;

      SearchResponse<ObjectNode> response = getClient().search(s -> s.index(indexName)
          .query(esQuery)
          .from(query.getFrom())
          .size(scope == DETAIL ? query.getSize() : 0)
          .trackTotalHits(trackHits)
          .source(sourceConfigBuilder.build())
          .sort(sortOptions)
          .aggregations(aggregations),
          ObjectNode.class);

      log.debug("Response /{}/{}", indexName, type);
      if (log.isTraceEnabled())
        log.trace("Response /{}/{}: totalHits={}", indexName, type,
            response == null ? 0 : response.hits().total().value());

      return new ESResponseDocumentResults(response, objectMapper);
    });
  }

  @Override
  public DocumentResults cover(String indexName, String type, Query query, Properties aggregationProperties,
      @Nullable IdFilter idFilter) {
    return esSearchService.withPluginClassLoader(() -> {
      org.opensearch.client.opensearch._types.query_dsl.Query filter = idFilter == null ? null
          : getIdQueryBuilder(idFilter);

      org.opensearch.client.opensearch._types.query_dsl.Query queryBuilder = query.isEmpty() || !query.hasQueryBuilder()
          ? new MatchAllQuery.Builder().build()._toQuery()
          : ((OSQuery) query).getQueryBuilder();

      org.opensearch.client.opensearch._types.query_dsl.Query theQuery = filter == null ? queryBuilder
          : BoolQuery.of(q -> q.must(queryBuilder, filter))._toQuery();

      log.debug("Request /{}/{}", indexName, type);
      if (log.isTraceEnabled())
        log.trace("Request /{}/{}: {}", indexName, type, theQuery._get().toString());
      SearchResponse<ObjectNode> response = null;

      try {
        TrackHits trackHits = new TrackHits.Builder().enabled(true).build();
        SourceConfig sourceConfig = new SourceConfig.Builder().fetch(false).build();
        Aggregation globalAggregation = new GlobalAggregation.Builder().build()._toAggregation();

        Map<String, Aggregation> aggregations = new HashMap<>();
        aggregations.put(AGG_TOTAL_COUNT, globalAggregation);

        Map<String, Properties> subAggregationProperties = query.getAggregationBuckets().stream()
            .collect(Collectors.toMap(b -> b, b -> aggregationProperties));
        aggregationParser.setLocales(esSearchService.getConfigurationProvider().getLocales());
        Map<String, Aggregation> parsedAggregationsFromProperties = aggregationParser
            .getAggregations(aggregationProperties, subAggregationProperties);
        aggregations.putAll(parsedAggregationsFromProperties);

        org.opensearch.client.opensearch._types.query_dsl.Query esQuery = theQuery;

        response = getClient().search(s -> s.index(indexName)
            .query(esQuery)
            .from(0)
            .size(0)
            .trackTotalHits(trackHits)
            .source(sourceConfig)
            .aggregations(aggregations),
            ObjectNode.class);
      } catch (IOException e) {
        throw new UncheckedIOException(String.format("Failed to cover %s", indexName), e);
      }

      log.debug("Response /{}/{}", indexName, type);
      if (log.isTraceEnabled())
        log.trace("Response /{}/{}: totalHits={}", indexName, type,
            response == null ? 0 : response.hits().total().value());

      return new ESResponseDocumentResults(response, objectMapper);
    });
  }

  @Override
  public DocumentResults cover(String indexName, String type, Query query, Properties aggregationProperties,
      Map<String, Properties> subAggregationProperties, @Nullable IdFilter idFilter) {
    return esSearchService.withPluginClassLoader(() -> {
      org.opensearch.client.opensearch._types.query_dsl.Query filter = idFilter == null ? null
          : getIdQueryBuilder(idFilter);
      org.opensearch.client.opensearch._types.query_dsl.Query queryBuilder = query.isEmpty() || !query.hasQueryBuilder()
          ? new MatchAllQuery.Builder().build()._toQuery()
          : ((OSQuery) query).getQueryBuilder();

      org.opensearch.client.opensearch._types.query_dsl.Query theQuery = filter == null ? queryBuilder
          : BoolQuery.of(q -> q.must(queryBuilder, filter))._toQuery();

      log.debug("Request /{}/{}", indexName, type);
      if (log.isTraceEnabled())
        log.trace("Request /{}/{}: {}", indexName, type, theQuery._get().toString());
      SearchResponse<ObjectNode> response = null;

      try {
        TrackHits trackHits = new TrackHits.Builder().enabled(true).build();
        SourceConfig sourceConfig = new SourceConfig.Builder().fetch(false).build();
        Aggregation globalAggregation = new GlobalAggregation.Builder().build()._toAggregation();

        Map<String, Aggregation> aggregations = new HashMap<>();
        aggregations.put(AGG_TOTAL_COUNT, globalAggregation);

        aggregationParser.setLocales(esSearchService.getConfigurationProvider().getLocales());
        Map<String, Aggregation> parsedAggregationsFromProperties = aggregationParser
            .getAggregations(aggregationProperties, subAggregationProperties);
        aggregations.putAll(parsedAggregationsFromProperties);

        org.opensearch.client.opensearch._types.query_dsl.Query esQuery = theQuery;

        response = getClient().search(s -> s.index(indexName)
            .query(esQuery)
            .from(0)
            .size(0)
            .trackTotalHits(trackHits)
            .source(sourceConfig)
            .aggregations(aggregations),
            ObjectNode.class);
      } catch (IOException e) {
        throw new UncheckedIOException(String.format("Failed to cover %s", indexName), e);
      }
      log.debug("Response /{}/{}", indexName, type);
      if (log.isTraceEnabled())
        log.trace("Response /{}/{}: totalHits={}", indexName, type,
            response == null ? 0 : response.hits().total().value());

      return new ESResponseDocumentResults(response, objectMapper);
    });
  }

  @Override
  public DocumentResults aggregate(String indexName, String type, Query query, Properties aggregationProperties,
      IdFilter idFilter) {
    return esSearchService.withPluginClassLoader(() -> {
      org.opensearch.client.opensearch._types.query_dsl.Query filter = idFilter == null ? null
          : getIdQueryBuilder(idFilter);
      org.opensearch.client.opensearch._types.query_dsl.Query queryBuilder = query.isEmpty() || !query.hasQueryBuilder()
          ? new MatchAllQuery.Builder().build()._toQuery()
          : ((OSQuery) query).getQueryBuilder();

      org.opensearch.client.opensearch._types.query_dsl.Query theQuery = filter == null ? queryBuilder
          : BoolQuery.of(q -> q.must(queryBuilder, filter))._toQuery();

      log.debug("Request /{}/{}", indexName, type);
      if (log.isTraceEnabled())
        log.trace("Request /{}/{}: {}", indexName, type, theQuery._get().toString());
      SearchResponse<ObjectNode> response = null;
      try {
        TrackHits trackHits = new TrackHits.Builder().enabled(true).build();
        SourceConfig sourceConfig = new SourceConfig.Builder().fetch(false).build();
        Aggregation globalAggregation = new GlobalAggregation.Builder().build()._toAggregation();

        Map<String, Aggregation> aggregations = new HashMap<>();
        aggregations.put(AGG_TOTAL_COUNT, globalAggregation);

        aggregationParser.setLocales(esSearchService.getConfigurationProvider().getLocales());
        Map<String, Aggregation> parsedAggregationsFromProperties = aggregationParser
            .getAggregations(aggregationProperties, null);
        aggregations.putAll(parsedAggregationsFromProperties);

        org.opensearch.client.opensearch._types.query_dsl.Query esQuery = theQuery;

        response = getClient().search(s -> s.index(indexName)
            .query(esQuery)
            .from(0)
            .size(0)
            .trackTotalHits(trackHits)
            .source(sourceConfig)
            .aggregations(aggregations),
            ObjectNode.class);
      } catch (IOException e) {
        throw new UncheckedIOException(String.format("Failed to aggregate %s", indexName), e);
      }
      log.debug("Response /{}/{}", indexName, type);
      if (log.isTraceEnabled())
        log.trace("Response /{}/{}: totalHits={}", indexName, type,
            response == null ? 0 : response.hits().total().value());

      return new ESResponseDocumentResults(response, objectMapper);
    });
  }

  @Override
  public DocumentResults find(String indexName, String type, String rql, IdFilter idFilter) {
    return esSearchService.withPluginClassLoader(() -> {
      org.opensearch.client.opensearch._types.query_dsl.Query filter = idFilter == null ? null
          : getIdQueryBuilder(idFilter);

      RQLQuery query = new RQLQuery(rql);
      org.opensearch.client.opensearch._types.query_dsl.Query queryBuilder = query.isEmpty() || !query.hasQueryBuilder()
          ? new MatchAllQuery.Builder().build()._toQuery()
          : ((OSQuery) query).getQueryBuilder();

      org.opensearch.client.opensearch._types.query_dsl.Query theQuery = filter == null ? queryBuilder
          : BoolQuery.of(q -> q.must(queryBuilder, filter))._toQuery();

      log.debug("Request /{}/{}", indexName, type);
      if (log.isTraceEnabled())
        log.trace("Request /{}/{}: {}", indexName, type, theQuery._get().toString());
      SearchResponse<ObjectNode> response = null;
      try {
        org.opensearch.client.opensearch._types.query_dsl.Query esQuery = theQuery;

        List<SortOptions> sortOptions = new ArrayList<>();

        if (query.hasSortBuilders()) {
          sortOptions.addAll(toSortOptions(query.getSortBuilders(), sortableFields(indexName, type)));
        } else {
          sortOptions.add(new SortOptions.Builder()
              .score(score -> score.order(org.opensearch.client.opensearch._types.SortOrder.Desc)).build());
        }

        response = getClient().search(s -> s.index(indexName)
            .query(esQuery)
            .from(query.getFrom())
            .size(query.getSize())
            .sort(sortOptions),
            ObjectNode.class);
      } catch (IOException e) {
        throw new UncheckedIOException(String.format("Failed to find %s", indexName), e);
      }
      log.debug("Response /{}/{}", indexName, type);

      return new ESResponseDocumentResults(response, objectMapper);
    });
  }

  @Override
  public DocumentResults count(String indexName, String type, String rql, IdFilter idFilter) {
    return esSearchService.withPluginClassLoader(() -> {
      org.opensearch.client.opensearch._types.query_dsl.Query filter = idFilter == null ? null
          : getIdQueryBuilder(idFilter);
      RQLQuery query = new RQLQuery(rql);

      List<String> aggregations = query.getAggregations();
      if (query.getAggregations() != null && !aggregations.isEmpty()) {
        return countWithAggregations(indexName, type, rql, idFilter);
      }

      org.opensearch.client.opensearch._types.query_dsl.Query queryBuilder = query.isEmpty() || !query.hasQueryBuilder()
          ? new MatchAllQuery.Builder().build()._toQuery()
          : ((OSQuery) query).getQueryBuilder();
      org.opensearch.client.opensearch._types.query_dsl.Query countQueryBuilder = filter == null ? queryBuilder
          : BoolQuery.of(q -> q.must(queryBuilder, filter))._toQuery();

      log.debug("Request /{}/{}", indexName, type);
      if (log.isTraceEnabled())
        log.trace("Request /{}/{}: {}", indexName, type, countQueryBuilder._get().toString());
      CountResponse response = null;
      try {
        response = getClient().count(r -> r.index(indexName).query(countQueryBuilder));
      } catch (IOException e) {
        log.error("Failed to count {} - {}", indexName, e);
      }
      log.debug("Response /{}/{}", indexName, type);

      return new ESResponseCountResults(response);
    });
  }

  /**
   * Translate the RQL sort specifications. A field other than _score gets the unmapped type and missing options, so
   * that sorting on a field absent from the index mapping does not fail the search. A field with the case-insensitive
   * sort sub-field in the searched index is sorted on it, then on the field itself so that values differing only by
   * case or accents keep a stable order.
   *
   * @param sortable sortable field predicate, fetched only when a field (other than _score) is sorted
   */
  static List<SortOptions> toSortOptions(List<Map.Entry<String, String>> sorts,
                                         Supplier<Predicate<String>> sortable) {
    return toSortOptions(sorts, sortable, true);
  }

  private static List<SortOptions> toSortOptions(List<Map.Entry<String, String>> sorts,
                                                 Supplier<Predicate<String>> sortable, boolean lenient) {
    List<SortOptions> sortOptions = new ArrayList<>();
    for (Map.Entry<String, String> sort : sorts) {
      String fieldName = sort.getKey();
      org.opensearch.client.opensearch._types.SortOrder order =
          org.opensearch.client.opensearch._types.SortOrder.valueOf(sort.getValue());
      boolean score = "_score".equals(fieldName);
      if (!score && sortable.get().test(fieldName))
        sortOptions.add(toSortOption(fieldName + ".sort", order, lenient));
      sortOptions.add(toSortOption(fieldName, order, lenient && !score));
    }
    return sortOptions;
  }

  private static SortOptions toSortOption(String fieldName, org.opensearch.client.opensearch._types.SortOrder order,
                                          boolean lenient) {
    return SortOptions.of(s -> s.field(f -> {
      f.field(fieldName).order(order);
      if (lenient) f.unmappedType(org.opensearch.client.opensearch._types.mapping.FieldType.Keyword)
          .missing(FieldValue.of("_last"));
      return f;
    }));
  }

  /**
   * The sort of a documents page, see {@link #toSortOptions(List, Supplier)} but without the unmapped type and missing
   * options, then the id so that the documents with the same value keep the same order from one page to the next.
   */
  static List<SortOptions> toDocumentsSortOptions(String sort, String order, Supplier<Predicate<String>> sortable) {
    if ("id".equals(sort)) return toSortOptions(List.of(Map.entry(sort, order)), () -> f -> false, false);
    List<SortOptions> sortOptions = toSortOptions(List.of(Map.entry(sort, order)), sortable, false);
    sortOptions.add(SortOptions.of(s -> s.field(f -> f.field("id")
        .unmappedType(org.opensearch.client.opensearch._types.mapping.FieldType.Keyword)
        .order(org.opensearch.client.opensearch._types.SortOrder.Asc))));
    return sortOptions;
  }

  /**
   * The sortable fields of the index mapping, fetched on first use only (a request to OpenSearch).
   */
  private Supplier<Predicate<String>> sortableFields(String indexName, String type) {
    return Suppliers.memoize(() -> esSearchService.getIndexer().getIndexfieldMapping(indexName, type)
        instanceof ESIndexer.IndexFieldMappingImpl mapping ? mapping::isSortable : f -> false);
  }

  /**
   * Client code does not require a total count but a count per aggregation.
   *
   * @param indexName
   * @param type
   * @param rql
   * @param idFilter
   * @return
   */
  private DocumentResults countWithAggregations(String indexName, String type, String rql, IdFilter idFilter) {
    org.opensearch.client.opensearch._types.query_dsl.Query filter = idFilter == null ? null
        : getIdQueryBuilder(idFilter);
    RQLQuery query = new RQLQuery(rql);
    org.opensearch.client.opensearch._types.query_dsl.Query queryBuilder = query.isEmpty() || !query.hasQueryBuilder()
        ? new MatchAllQuery.Builder().build()._toQuery()
        : ((OSQuery) query).getQueryBuilder();

    org.opensearch.client.opensearch._types.query_dsl.Query theQuery = filter == null ? queryBuilder
        : BoolQuery.of(q -> q.must(queryBuilder, filter))._toQuery();

    log.debug("Request /{}/{}", indexName, type);
    if (log.isTraceEnabled())
      log.trace("Request /{}/{}: {}", indexName, type, theQuery._get().toString());
    SearchResponse<ObjectNode> response = null;
    try {
      org.opensearch.client.opensearch._types.query_dsl.Query esQuery = theQuery;

      Map<String, Aggregation> aggregations = new HashMap<>();

      for (String field : query.getAggregations()) {
        aggregations.put(field,
            TermsAggregation.of(agg -> agg.field(field).size(Short.toUnsignedInt(Short.MAX_VALUE)))._toAggregation());
      }

      response = getClient().search(s -> s.index(indexName)
          .query(esQuery)
          .from(0)
          .size(0)
          .aggregations(aggregations),
          ObjectNode.class);
    } catch (IOException e) {
      throw new UncheckedIOException(String.format("Failed to count %s", indexName), e);
    }
    log.debug("Response /{}/{}", indexName, type);

    return new ESResponseDocumentResults(response, objectMapper);
  }

  @Override
  public List<String> suggest(String indexName, String type, int limit, String locale, String queryString,
      String defaultFieldNamePattern) {
    return esSearchService.withPluginClassLoader(() -> {
      String localizedFieldName = String.format(defaultFieldNamePattern, locale);
      String fieldName = localizedFieldName.replace(".analyzed", "");

      org.opensearch.client.opensearch._types.query_dsl.Query query = QueryStringQuery
          .of(q -> q.query(queryString).defaultField(localizedFieldName).defaultOperator(Operator.Or))._toQuery();

      log.debug("Request /{}/{}", indexName, type);
      if (log.isTraceEnabled())
        log.trace("Request /{}/{}: {}", indexName, type, query._get().toString());
      List<String> names = Lists.newArrayList();

      try {
        org.opensearch.client.opensearch._types.query_dsl.Query esQuery = query;

        SourceConfig sourceConfig = new SourceConfig.Builder().filter(SourceFilter.of(s -> s.includes(fieldName)))
            .build();
        SortOptions sortOption = new SortOptions.Builder()
            .score(score -> score.order(org.opensearch.client.opensearch._types.SortOrder.Desc)).build();

        SearchResponse<ObjectNode> response = getClient().search(s -> s.index(indexName)
            .query(esQuery)
            .from(0)
            .size(limit)
            .source(sourceConfig)
            .sort(sortOption),
            ObjectNode.class);

        response.hits().hits().forEach(hit -> {
          String value = ESHitSourceMapHelper.flattenMap(objectMapper, hit).get(fieldName).toLowerCase();
          names.add(Joiner.on(" ").join(Splitter.on(" ").trimResults().splitToList(value).stream()
              .filter(str -> !str.contains("[") && !str.contains("(") && !str.contains("{") && !str.contains("]")
                  && !str.contains(")") && !str.contains("}"))
              .map(str -> str.replace(":", "").replace(",", ""))
              .filter(str -> !str.isEmpty()).collect(Collectors.toList())));
        });

      } catch (IOException e) {
        log.error("Failed to suggest {} - {}", indexName, e);
      }
      log.debug("Response /{}/{}", indexName, type);

      return names;
    });
  }

  @Override
  public InputStream getDocumentById(String indexName, String type, String id) {
    return esSearchService.withPluginClassLoader(() -> {
      org.opensearch.client.opensearch._types.query_dsl.Query query = IdsQuery.of(iq -> iq.values(id))._toQuery();

      log.debug("Request: /{}/{}", indexName, type);
      if (log.isTraceEnabled())
        log.trace("Request /{}/{}: {}", indexName, type, query._get().toString());
      SearchResponse<ObjectNode> response = null;
      try {
        org.opensearch.client.opensearch._types.query_dsl.Query esQuery = query;

        response = getClient().search(s -> s.index(indexName)
            .query(esQuery),
            ObjectNode.class);
      } catch (IOException e) {
        log.error("Failed to get document by ID {} - {}", indexName, e);
      }
      log.debug("Response /{}/{}", indexName, type);

      if (response == null || response.hits().total().value() == 0)
        return null;
      return new ByteArrayInputStream(response.hits().hits().get(0).source().toString().getBytes());
    });
  }

  @Override
  public InputStream getDocumentByClassName(String indexName, String type, Class clazz, String id) {
    return esSearchService.withPluginClassLoader(() -> {
      org.opensearch.client.opensearch._types.query_dsl.Query classNameQuery = QueryStringQuery
          .of(q -> q.query(clazz.getSimpleName()).fields("className"))._toQuery();

      org.opensearch.client.opensearch._types.query_dsl.Query query = BoolQuery
          .of(q -> q.must(classNameQuery, IdsQuery.of(iq -> iq.values(id))._toQuery()))._toQuery();

      log.debug("Request /{}/{}", indexName, type);
      if (log.isTraceEnabled())
        log.trace("Request /{}/{}: {}", indexName, type, query._get().toString());
      SearchResponse<ObjectNode> response = null;
      try {
        org.opensearch.client.opensearch._types.query_dsl.Query esQuery = query;

        response = getClient().search(s -> s.index(indexName)
            .query(esQuery),
            ObjectNode.class);
      } catch (IOException e) {
        log.error("Failed to get document by class name {} - {}", indexName, e);
      }
      log.debug("Response /{}/{}", indexName, type);

      if (response == null || response.hits().total().value() == 0)
        return null;
      return new ByteArrayInputStream(response.hits().hits().get(0).source().toString().getBytes());
    });
  }

  @Override
  public DocumentResults getDocumentsByClassName(String indexName, String type, Class clazz, int from, int limit,
      String sort, String order, String queryString,
      TermFilter termFilter, IdFilter idFilter) {
    return esSearchService.withPluginClassLoader(() -> {
      org.opensearch.client.opensearch._types.query_dsl.Query classNameQuery = QueryStringQuery
          .of(q -> q.query(clazz.getSimpleName()).fields("className"))._toQuery();

      BoolQuery.Builder boolQuery = new BoolQuery.Builder().must(classNameQuery);

      if (queryString != null) {
        boolQuery.must(QueryStringQuery.of(q -> q.query(queryString))._toQuery());
      }

      org.opensearch.client.opensearch._types.query_dsl.Query postFilter = getPostFilter(termFilter, idFilter);

      org.opensearch.client.opensearch._types.query_dsl.Query execQuery = postFilter == null
          ? boolQuery.build()._toQuery()
          : boolQuery.must(postFilter).build()._toQuery();

      log.debug("Request /{}/{}", indexName, type);
      if (log.isTraceEnabled())
        log.trace("Request /{}/{}: {}", indexName, type, execQuery._get().toString());
      SearchResponse<ObjectNode> response = null;
      try {
        org.opensearch.client.opensearch._types.query_dsl.Query esQuery = execQuery;

        org.opensearch.client.opensearch._types.SortOrder sortOrder = Strings.isNullOrEmpty(order)
            ? org.opensearch.client.opensearch._types.SortOrder.Asc
            : org.opensearch.client.opensearch._types.SortOrder
                .valueOf(order.substring(0, 1).toUpperCase() + order.substring(1).toLowerCase());

        SortOptions sortOption = sort != null
            ? new SortOptions.Builder().field(FieldSort.of(s -> s.field(sort).order(sortOrder))).build()
            : new SortOptions.Builder()
                .score(score -> score.order(org.opensearch.client.opensearch._types.SortOrder.Desc)).build();

        response = getClient().search(s -> s.index(indexName)
            .query(esQuery)
            .from(from)
            .size(limit)
            .sort(sortOption),
            ObjectNode.class);
      } catch (IOException e) {
        throw new UncheckedIOException(String.format("Failed to get documents by class name %s", indexName), e);
      }
      log.debug("Response /{}/{}", indexName, type);

      return new ESResponseDocumentResults(response, objectMapper);
    });
  }

  @Override
  public DocumentResults getDocuments(String indexName, String type, int from, int limit, @Nullable String sort,
      @Nullable String order, @Nullable String queryString, @Nullable TermFilter termFilter,
      @Nullable IdFilter idFilter, @Nullable List<String> fields, @Nullable List<String> excludedFields) {
    return esSearchService.withPluginClassLoader(() -> {
      QueryStringQuery.Builder query = queryString != null ? new QueryStringQuery.Builder().query(queryString) : null;
      if (query != null && fields != null)
        query.fields(fields);
      org.opensearch.client.opensearch._types.query_dsl.Query postFilter = getPostFilter(termFilter, idFilter);

      org.opensearch.client.opensearch._types.query_dsl.Query execQuery = postFilter == null
          ? (query == null ? new MatchAllQuery.Builder().build()._toQuery() : query.build()._toQuery())
          : query == null ? postFilter
              : BoolQuery.of(q -> q.must(query.build()._toQuery()).filter(postFilter))._toQuery();

      if (excludedFields != null) {
        BoolQuery.Builder boolQueryBuilder = new BoolQuery.Builder();

        excludedFields.forEach(f -> boolQueryBuilder
            .mustNot(BoolQuery.of(q -> q.must(TermQuery.of(termQ -> termQ.field(f).value(FieldValue.of("true")))._toQuery(),
                ExistsQuery.of(existQ -> existQ.field(f))._toQuery()))._toQuery()));

        execQuery = boolQueryBuilder.must(execQuery).build()._toQuery();
      }

      log.debug("Request /{}/{}", indexName, type);
      if (log.isTraceEnabled())
        log.trace("Request /{}/{}: {}", indexName, type, execQuery._get().toString());
      SearchResponse<ObjectNode> response = null;
      try {
        org.opensearch.client.opensearch._types.SortOrder sortOrder = Strings.isNullOrEmpty(order)
            ? org.opensearch.client.opensearch._types.SortOrder.Asc
            : org.opensearch.client.opensearch._types.SortOrder
                .valueOf(order.substring(0, 1).toUpperCase() + order.substring(1).toLowerCase());

        List<SortOptions> sortOptions = sort != null
            ? toDocumentsSortOptions(sort, sortOrder.name(), sortableFields(indexName, type))
            : List.of(new SortOptions.Builder()
                .score(score -> score.order(org.opensearch.client.opensearch._types.SortOrder.Desc)).build());

        org.opensearch.client.opensearch._types.query_dsl.Query finalQuery = execQuery;

        response = getClient().search(s -> s.index(indexName)
            .query(finalQuery)
            .from(from)
            .size(limit)
            // the exact total, not capped at 10000, so that the last pages of a long list can be reached
            .trackTotalHits(t -> t.enabled(true))
            .sort(sortOptions),
            ObjectNode.class);
      } catch (IOException e) {
        throw new UncheckedIOException(String.format("Failed to get documents %s", indexName), e);
      }
      log.debug("Response /{}/{}", indexName, type);

      return new ESResponseDocumentResults(response, objectMapper);
    });
  }

  @Override
  public long countDocumentsWithField(String indexName, String type, String field) {
    return esSearchService.withPluginClassLoader(() -> {
      org.opensearch.client.opensearch._types.query_dsl.Query theQuery = BoolQuery
          .of(q -> q.must(m -> m.exists(ExistsQuery.of(existsQ -> existsQ.field(field)))))._toQuery();

      try {
        log.debug("Request /{}/{}: {}", indexName, type, theQuery);
        if (log.isTraceEnabled())
          log.trace("Request /{}/{}: {}", indexName, type, theQuery._get().toString());

        org.opensearch.client.opensearch._types.query_dsl.Query esQuery = theQuery;

        String cleanedField = field.replaceAll("\\.", "-");
        TermsAggregation termsAggregation = TermsAggregation
            .of(agg -> agg.field(field).size(Short.toUnsignedInt(Short.MAX_VALUE)));

        SearchResponse<ObjectNode> response = getClient().search(s -> s.index(indexName)
            .query(esQuery)
            .from(0)
            .size(0)
            .aggregations(cleanedField, termsAggregation._toAggregation()),
            ObjectNode.class);

        log.debug("Response /{}/{}: {}", indexName, type, response);

        return (long) response.aggregations().get(cleanedField).sterms().buckets().array().stream().map(a -> a.key()).distinct()
            .collect(Collectors.toList()).size();
      } catch (OpenSearchException | IOException e) {
        log.warn("Count of Studies With Variables failed", e);
        return 0L;
      }
    });
  }

  @Override
  public Map<Object, Object> harmonizationStatusAggregation(String datasetId, int size, String aggregationFieldName,
      String statusFieldName) {
    return esSearchService.withPluginClassLoader(() -> {
      org.opensearch.client.opensearch._types.query_dsl.Query queryPart = BoolQuery
          .of(q -> q.must(TermQuery.of(tq -> tq.field("datasetId").value(FieldValue.of(datasetId)))._toQuery()))._toQuery();

      TermsAggregation firstLevelTermsAggregation = TermsAggregation
          .of(agg -> agg.field(aggregationFieldName).size(size));
      Aggregation aggregation = Aggregation.of(a -> a.terms(firstLevelTermsAggregation).aggregations("status",
          TermsAggregation.of(agg -> agg.field(statusFieldName))._toAggregation()));

      String cleanedField = aggregationFieldName.replaceAll("\\.", "-");
      try {
        if (log.isTraceEnabled())
          log.trace("Request /{}: {}/{}", datasetId, queryPart._get().toString(), aggregation._get().toString());

        SearchResponse<ObjectNode> response = getClient().search(s -> s.index("hvariable-published")
            .query(queryPart)
            .from(0)
            .size(0)
            .aggregations(cleanedField, aggregation),
            ObjectNode.class);

        return response.aggregations().get(aggregationFieldName).sterms().buckets().array().stream()
          .collect(Collectors.toMap(
            b -> b.key(),
            b -> b.aggregations().get("status").sterms().buckets().array().stream()
              .collect(Collectors.toMap(
                sb -> sb.key(),
                sb -> sb.docCount()
              ))
          ));
      } catch (OpenSearchException | IOException e) {
        log.error("Failed to get harmonization aggregation for {} - {}", datasetId, e);
        return null;
      }
    });
  }

  //
  // Private methods
  //

  private org.opensearch.client.opensearch._types.query_dsl.Query getPostFilter(TermFilter termFilter,
      IdFilter idFilter) {
    org.opensearch.client.opensearch._types.query_dsl.Query filter = null;

    if (idFilter != null) {
      filter = getIdQueryBuilder(idFilter);
    }

    if (termFilter != null && termFilter.getValue() != null) {
      TermQuery filterBy = TermQuery.of(q -> q.field(termFilter.getField()).value(FieldValue.of(termFilter.getValue())));

      if (filter == null) {
        filter = filterBy._toQuery();
      } else {
        List<org.opensearch.client.opensearch._types.query_dsl.Query> mustQueries = new ArrayList<>();
        mustQueries.add(filter);
        mustQueries.add(filterBy._toQuery());
        filter = BoolQuery.of(q -> q.must(mustQueries))._toQuery();
      }
    }

    return filter;
  }

  private org.opensearch.client.opensearch._types.query_dsl.Query getIdQueryBuilder(IdFilter idFilter) {
    if (idFilter instanceof PathFilter)
      return getPathQueryBuilder((PathFilter) idFilter);

    Collection<String> ids = idFilter.getValues();

    if (ids.isEmpty()) {
      return BoolQuery.of(q -> q.mustNot(ExistsQuery.of(exQ -> exQ.field("id"))._toQuery()))._toQuery();
    } else if ("id".equals(idFilter.getField())) {
      return IdsQuery.of(q -> q.values(ids.stream().collect(Collectors.toList())))._toQuery();
    } else {
      List<org.opensearch.client.opensearch._types.query_dsl.Query> termQueries = ids.stream()
          .map(id -> TermQuery.of(q -> q.field(idFilter.getField()).value(FieldValue.of(id)))._toQuery()).collect(Collectors.toList());

      // FIXME filter = QueryBuilders.termsQuery(idFilter.getField(), ids);

      return BoolQuery.of(q -> q.should(termQueries))._toQuery();
    }
  }

  private org.opensearch.client.opensearch._types.query_dsl.Query getPathQueryBuilder(PathFilter pathFilter) {
    List<org.opensearch.client.opensearch._types.query_dsl.Query> includes = pathFilter.getValues().stream()
        .map(path -> path.endsWith("/") ? PrefixQuery.of(q -> q.field(pathFilter.getField()).value(path))._toQuery()
            : TermQuery.of(q -> q.field(pathFilter.getField()).value(FieldValue.of(path)))._toQuery())
        .collect(Collectors.toList());

    List<org.opensearch.client.opensearch._types.query_dsl.Query> excludes = pathFilter.getExcludedValues().stream()
        .map(path -> PrefixQuery.of(q -> q.field(pathFilter.getField()).value(path))._toQuery())
        .collect(Collectors.toList());

    BoolQuery.Builder includedFilter = new BoolQuery.Builder();
    includes.forEach(includedFilter::should);
    if (excludes.isEmpty())
      return includedFilter.build()._toQuery();

    BoolQuery.Builder excludedFilter = new BoolQuery.Builder();
    excludes.forEach(excludedFilter::should);

    return BoolQuery.of(q -> q
        .must(includedFilter.build()._toQuery())
        .mustNot(excludedFilter.build()._toQuery()))._toQuery();
  }

  /**
   * Returns the default source filtering fields. A NULL signifies the whole
   * source to be included
   */
  private List<String> getSourceFields(Query query, List<String> mandatorySourceFields) {
    List<String> sourceFields = query.getSourceFields();

    if (sourceFields != null && !sourceFields.isEmpty()) {
      sourceFields.addAll(mandatorySourceFields);
    }

    return sourceFields;
  }

  private OpenSearchClient getClient() {
    return esSearchService.getClient();
  }

}
