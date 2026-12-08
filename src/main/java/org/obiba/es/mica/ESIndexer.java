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

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.google.common.collect.Iterables;
import com.jayway.jsonpath.Configuration;
import com.jayway.jsonpath.JsonPath;
import com.jayway.jsonpath.Option;
import com.jayway.jsonpath.ReadContext;

import org.obiba.mica.spi.search.IndexFieldMapping;
import org.obiba.mica.spi.search.Indexable;
import org.obiba.mica.spi.search.Indexer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.domain.Persistable;

import org.opensearch.client.opensearch.OpenSearchClient;
import org.opensearch.client.opensearch._types.FieldValue;
import org.opensearch.client.opensearch._types.mapping.KeywordProperty;
import org.opensearch.client.opensearch._types.mapping.Property;
import org.opensearch.client.opensearch.core.BulkRequest;
import org.opensearch.client.opensearch.core.BulkResponse;
import org.opensearch.client.opensearch.core.DeleteByQueryRequest;
import org.opensearch.client.opensearch.core.DeleteRequest;
import org.opensearch.client.opensearch.core.IndexRequest;
import org.opensearch.client.opensearch.core.bulk.BulkResponseItem;
import org.opensearch.client.opensearch.indices.CreateIndexRequest;
import org.opensearch.client.opensearch.indices.CreateIndexResponse;
import org.opensearch.client.opensearch.indices.DeleteIndexRequest;
import org.opensearch.client.opensearch.indices.OpenSearchIndicesClient;
import org.opensearch.client.opensearch.indices.ExistsRequest;
import org.opensearch.client.opensearch.indices.GetMappingRequest;
import org.opensearch.client.opensearch.indices.GetMappingResponse;
import org.opensearch.client.opensearch.indices.IndexSettings;
import org.opensearch.client.opensearch.indices.get_mapping.IndexMappingRecord;
import org.opensearch.client.json.JsonData;
import org.opensearch.client.transport.endpoints.BooleanResponse;

import javax.annotation.Nullable;
import java.io.IOException;
import java.io.StringReader;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class ESIndexer implements Indexer {

  private static final Logger log = LoggerFactory.getLogger(ESIndexer.class);

  private static final int MAX_SIZE = 10000;

  private final ESSearchEngineService esSearchService;

  public ESIndexer(ESSearchEngineService esSearchService) {
    this.esSearchService = esSearchService;
  }

  @Override
  public void index(String indexName, Persistable<String> persistable) {
    index(indexName, persistable, null);
  }

  @Override
  public void index(String indexName, Persistable<String> persistable, Persistable<String> parent) {
    esSearchService.withPluginClassLoader(() -> {
      log.debug("Indexing for indexName [{}] indexableObject [{}]", indexName, persistable);
      createIndexIfNeeded(indexName);
      IndexRequest<Map<String, Object>> indexRequest = getIndexRequestBuilder(indexName, persistable.getId(), toJson(persistable),
          parent == null ? null : parent.getId());

      try {
        getClient().index(indexRequest);
      } catch (IOException e) {
        log.error("Failed to index {} in index {} - {}", persistable.getId(), indexName, e);
      }
    });
  }

  @Override
  public void index(String indexName, Indexable indexable) {
    index(indexName, indexable, null);
  }

  @Override
  public void index(String indexName, Indexable indexable, Indexable parent) {
    esSearchService.withPluginClassLoader(() -> {
      log.debug("Indexing for indexName [{}] indexableObject [{}]", indexName, indexable);
      createIndexIfNeeded(indexName);
      IndexRequest<Map<String, Object>> indexRequest = getIndexRequestBuilder(indexName, indexable.getId(), toJson(indexable),
          parent == null ? null : parent.getId());

      try {
        getClient().index(indexRequest);
      } catch (IOException e) {
        log.error("Failed to index {} in index {} - {}", indexable.getId(), indexName, e);
      }
    });
  }

  @Override
  synchronized public void reIndexAllIndexables(String indexName, Iterable<? extends Indexable> persistables) {
    if (hasIndex(indexName))
      dropIndex(indexName);
    indexAllIndexables(indexName, persistables, null);
  }

  @Override
  synchronized public void reindexAll(String indexName, Iterable<? extends Persistable<String>> persistables) {
    if (hasIndex(indexName))
      dropIndex(indexName);
    indexAll(indexName, persistables, null);
  }

  @Override
  public void indexAll(String indexName, Iterable<? extends Persistable<String>> persistables) {
    indexAll(indexName, persistables, null);
  }

  @Override
  public void indexAll(String indexName, Iterable<? extends Persistable<String>> persistables,
      Persistable<String> parent) {
    esSearchService.withPluginClassLoader(() -> {
      log.debug("Indexing all for indexName [{}] persistableObjectNumber [{}]", indexName, Iterables.size(persistables));

      if (!persistables.iterator().hasNext()) {
        log.debug("No persistables to index for indexName [{}]", indexName);
        return;
      }

      createIndexIfNeeded(indexName);

      BulkRequest.Builder br = new BulkRequest.Builder();

      for (Persistable<String> persistable : persistables) {
        br.operations(
            op -> op.index(idx -> idx.index(indexName).id(persistable.getId()).document(toJsonData(persistable))));
      }

      try {
        BulkResponse bulkresponse = getClient().bulk(br.build());

        if (bulkresponse.errors()) {
          for (BulkResponseItem item : bulkresponse.items()) {
            if (item.error() != null) {
              log.error("Failed to bulk index {} [{}] - {} :: {}", item.id(), indexName, item.error().type(),
                  item.error().reason());
            }
          }
        }
      } catch (IOException e) {
        log.error("Failed to bulk index {} - {}", indexName, e);
      }
    });
  }

  @Override
  public void indexAllIndexables(String indexName, Iterable<? extends Indexable> indexables) {
    indexAllIndexables(indexName, indexables, null);
  }

  @Override
  public void indexAllIndexables(String indexName, Iterable<? extends Indexable> indexables,
      @Nullable String parentId) {
    esSearchService.withPluginClassLoader(() -> {
      log.debug("Indexing all indexables for indexName [{}] persistableObjectNumber [{}]", indexName,
          Iterables.size(indexables));

      if (!indexables.iterator().hasNext()) {
        log.debug("No indexables to index for indexName [{}]", indexName);
        return;
      }

      createIndexIfNeeded(indexName);

      BulkRequest.Builder br = new BulkRequest.Builder();

      for (Indexable indexable : indexables) {
        br.operations(op -> op.index(idx -> idx.index(indexName).id(indexable.getId()).document(toJsonData(indexable))));
      }

      try {
        BulkResponse bulkresponse = getClient().bulk(br.build());

        if (bulkresponse.errors()) {
          for (BulkResponseItem item : bulkresponse.items()) {
            if (item.error() != null) {
              log.error("Failed to bulk index {} [{}] - {} :: {}", item.id(), indexName, item.error().type(),
                  item.error().reason());
            }
          }
        }
      } catch (IOException e) {
        log.error("Failed to bulk index {} - {}", indexName, e);
      }
    });
  }

  @Override
  public void delete(String indexName, Persistable<String> persistable) {
    esSearchService.withPluginClassLoader(() -> {
      createIndexIfNeeded(indexName);
      try {
        getClient().delete(DeleteRequest.of(r -> r.index(indexName).id(persistable.getId())));
      } catch (IOException e) {
        log.error("Failed to delete document in index {} - {}", persistable.getId(), indexName, e);
      }
    });
  }

  @Override
  public void delete(String indexName, Indexable indexable) {
    esSearchService.withPluginClassLoader(() -> {
      createIndexIfNeeded(indexName);
      try {
        getClient().delete(DeleteRequest.of(r -> r.index(indexName).id(indexable.getId())));
      } catch (IOException e) {
        log.error("Failed to delete document in index {} - {}", indexable.getId(), indexName, e);
      }
    });
  }

  @Override
  public void delete(String indexName, String[] types, Map.Entry<String, String> termQuery) {
    esSearchService.withPluginClassLoader(() -> {
      if (!hasIndex(indexName))
        return;

      DeleteByQueryRequest deleteRequest = DeleteByQueryRequest.of(r -> r
          .index(indexName)
          .query(q -> q
              .term(t -> t
                  .field(termQuery.getKey()).value(FieldValue.of(termQuery.getValue())))));

      try {
        getClient().deleteByQuery(deleteRequest);
      } catch (IOException e) {
        log.error("Failed to delete document by query in index {} - {}", indexName, e);
      }
    });
  }

  @Override
  public void delete(String indexName, String type, Map.Entry<String, String> termQuery) {
    delete(indexName, type != null ? new String[] { type } : null, termQuery);
  }

  @Override
  public boolean hasIndex(String indexName) {
    return esSearchService.withPluginClassLoader(() -> {
      try {
        BooleanResponse exists = getClient().indices().exists(ExistsRequest.of(r -> r.index(indexName)));
        return exists.value();
      } catch (IOException e) {
        log.error("Failed to find index {} - {}", indexName, e);
      }
      return false;
    });
  }

  @Override
  public void dropIndex(String indexName) {
    esSearchService.withPluginClassLoader(() -> {
      try {
        getClient().indices().delete(DeleteIndexRequest.of(r -> r.index(indexName)));
      } catch (IOException e) {
        log.error("Failed to drop index index {} - {}", indexName, e);
      }
    });
  }

  @Override
  public IndexFieldMappingImpl getIndexfieldMapping(String indexName, String type) {
    return esSearchService.withPluginClassLoader(() ->
      new IndexFieldMappingImpl(hasIndex(indexName) ? getContext(indexName, type) : null,
          esSearchService.isCaseInsensitiveSort())
    );
  }

  //
  // Private methods
  //

  private ReadContext getContext(String indexName, String indexType) {
    try {
      GetMappingResponse result = getClient().indices().getMapping(GetMappingRequest.of(r -> r.index(indexName)));
      Map<String, IndexMappingRecord> mappings = result.result();
      IndexMappingRecord record = mappings.get(indexName);
      if (record == null) return null; // e.g. an alias, the mapping is keyed by the concrete index name

      Map<String, Property> mappingProperties = record.mappings().properties();

      String recordAsString = Configuration.defaultConfiguration().jsonProvider()
          .toJson(processMappingProperties(mappingProperties));
      return JsonPath.using(Configuration.defaultConfiguration().addOptions(Option.ALWAYS_RETURN_LIST))
          .parse(recordAsString);
    } catch (IOException e) {
      log.error("Failed to drop index index {} - {}", indexName, e);
    }

    return null;
  }

  private Map<String, Object> processMappingProperties(Map<String, Property> mappingProperties) {
    Map<String, Object> result = new HashMap<>();

    mappingProperties.forEach((key, property) -> {
      if (property._kind() == Property.Kind.Object) {
        Map<String, Object> anythingObjectRelated = new HashMap<>();
        anythingObjectRelated.put("properties", processMappingProperties(property.object().properties()));

        result.put(key, anythingObjectRelated);
      } else if (property._kind() == Property.Kind.Keyword) {
        KeywordProperty keywordProperty = property.keyword();

        Map<String, Object> anythingKeywordRelated = new HashMap<>();
        anythingKeywordRelated.put("type", property._kind().jsonValue());

        Map<String, Property> keywordFields = keywordProperty.fields();
        if (keywordFields != null && keywordFields.size() > 0) {
          Map<String, Object> anythingKeywordFieldsRelated = new HashMap<>();

          keywordFields.forEach((fieldKey, fieldProperty) -> {
            Map<String, Object> anythingKeywordFieldRelated = new HashMap<>();
            anythingKeywordFieldRelated.put("type", fieldProperty._kind().jsonValue());

            anythingKeywordFieldsRelated.put(fieldKey, anythingKeywordFieldRelated);
          });

          anythingKeywordRelated.put("fields", anythingKeywordFieldsRelated);
        }

        result.put(key, anythingKeywordRelated);
      } else {
        Map<String, Object> anythingElse = new HashMap<>();
        anythingElse.put("type", property._kind().jsonValue());

        result.put(key, anythingElse);
      }
    });

    return result;
  }

  private OpenSearchClient getClient() {
    return esSearchService.getClient();
  }

  private String toJson(Object obj) {
    try {
      return esSearchService.getObjectMapper().writeValueAsString(obj);
    } catch (JsonProcessingException e) {
      throw new RuntimeException("Cannot serialize " + obj + " to ElasticSearch", e);
    }
  }

  private Map<String, Object> toJsonData(Object obj) {
    return esSearchService.getObjectMapper().convertValue(obj, new TypeReference<Map<String, Object>>() {
    });
  }

  private IndexRequest<Map<String, Object>> getIndexRequestBuilder(String indexName, String id, String source, String parentId) {
    try {
      Map<String, Object> doc = esSearchService.getObjectMapper().readValue(source, new TypeReference<Map<String, Object>>() {});
      return IndexRequest.of(r -> r.index(indexName).id(id).routing(parentId).document(doc));
    } catch (IOException e) {
      throw new RuntimeException("Cannot parse JSON source for index " + indexName, e);
    }
  }

  private synchronized CreateIndexResponse createIndexIfNeeded(String indexName) {
    log.trace("Ensuring index existence for index {}", indexName);
    OpenSearchIndicesClient indicesAdmin = getClient().indices();

    if (!hasIndex(indexName)) {
      log.info("Creating index {}", indexName);

      IndexSettings.Builder indexSettingsBuilder = new IndexSettings.Builder();

      if (!esSearchService.getIndexSettings().equals("{}")) {
        indexSettingsBuilder.withJson(new StringReader(esSearchService.getIndexSettings()));
      }

      IndexSettings settings = indexSettingsBuilder
          .numberOfReplicas(Integer.toString(esSearchService.getNbReplicas()))
          .numberOfShards(Integer.toString(esSearchService.getNbShards())).build();
      try {
        CreateIndexResponse createdResponse = indicesAdmin
            .create(CreateIndexRequest.of(r -> r.index(indexName).settings(settings)));
        esSearchService.getIndexConfigurationListeners()
            .forEach(listener -> listener.onIndexCreated(esSearchService, indexName));

        return createdResponse;
      } catch (IOException e) {
        log.error("Failed to create index index {} - {}", indexName, e);
      }
    }

    return null;
  }


  static class IndexFieldMappingImpl implements IndexFieldMapping {

    private final ReadContext context;

    private final boolean caseInsensitiveSort;

    IndexFieldMappingImpl(ReadContext ctx, boolean caseInsensitiveSort) {
      this.context = ctx;
      this.caseInsensitiveSort = caseInsensitiveSort;
    }

    /**
     * Whether case-insensitive sorting is enabled and the field has the "sort" sub-field in the index mapping.
     */
    boolean isSortable(String fieldName) {
      if (!caseInsensitiveSort || context == null || fieldName == null || fieldName.isEmpty()) return false;
      // walk the exact field path: objects nest their fields in "properties", sub-fields are in "fields"
      Object node = Map.of("properties", context.json());
      for (String segment : fieldName.split("\\.")) {
        node = node instanceof Map<?, ?> map && map.get("properties") instanceof Map<?, ?> properties
            ? properties.get(segment) : null;
      }
      return node instanceof Map<?, ?> map && map.get("fields") instanceof Map<?, ?> fields
          && fields.containsKey("sort");
    }

    @Override
    public boolean isAnalyzed(String fieldName) {
      boolean analyzed = false;
      if (context != null) {
        List<Object> result = context.read(String.format("$..%s..analyzed", fieldName.replaceAll("\\.", "..")));
        analyzed = result.size() > 0;
      }

      return analyzed;
    }

  }

}
