/*
 * Copyright (c) 2026 OBiBa. All rights reserved.
 *
 * This program and the accompanying materials
 * are made available under the terms of the GNU Public License v3.0.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */

package org.obiba.es.mica.mapping;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.stream.Stream;

import org.apache.http.entity.ContentType;
import org.apache.http.entity.StringEntity;
import org.obiba.es.mica.ESSearchEngineService;
import org.obiba.mica.spi.search.ConfigurationProvider;
import org.obiba.mica.spi.search.Indexer;
import org.obiba.mica.spi.search.SearchEngineService;
import org.obiba.mica.spi.search.TaxonomyTarget;
import org.obiba.opal.core.domain.taxonomy.Taxonomy;
import org.obiba.opal.core.domain.taxonomy.Vocabulary;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.google.common.base.Strings;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;

import org.opensearch.client.Request;
import org.opensearch.client.RestClient;
import org.opensearch.client.opensearch.OpenSearchClient;

public abstract class AbstractIndexConfiguration implements Indexer.IndexConfigurationListener {
  private static final Logger log = LoggerFactory.getLogger(AbstractIndexConfiguration.class);
  private static final String TRUE = "true";
  private static final String KEYWORD = "keyword";
  private static final String LOCALIZED = "localized";
  private static final String TYPE = "type";
  private static final String STATIC = "static";
  private static final String FIELD = "field";
  private static final String STRING = "string";
  private static final int FREE_TEXT_IGNORE_ABOVE = 256;

  private static final String LANGUAGE_TAG_UNDETERMINED = "und";

  // top-level document fields that get the case-insensitive sort sub-field
  private static final List<String> SORTABLE = List.of("acronym", "name");

  private final ConfigurationProvider configurationProvider;

  AbstractIndexConfiguration(ConfigurationProvider configurationProvider) {
    this.configurationProvider = configurationProvider;
  }

  protected OpenSearchClient getClient(SearchEngineService searchEngineService) {
    return ((ESSearchEngineService) searchEngineService).getClient();
  }

  protected RestClient getRestClient(SearchEngineService searchEngineService) {
    return ((ESSearchEngineService) searchEngineService).getRestClient();
  }

  protected void putMappingJson(RestClient restClient, String indexName, String mappingJson) throws IOException {
    Request request = new Request("PUT", "/" + indexName + "/_mapping");
    request.setEntity(new StringEntity(mappingJson, ContentType.APPLICATION_JSON));
    restClient.performRequest(request);
  }

  /**
   * A copy of the target taxonomy, for building the index mapping. The provider returns the live taxonomy that RQL
   * and the UI use, so the vocabularies that the mapping adds (and that replace a configured vocabulary of the same
   * name) must go to the copy. The vocabularies are shared with the live taxonomy: read them, do not change them.
   */
  protected Taxonomy getTaxonomy() {
    Taxonomy live = getLiveTaxonomy();
    Taxonomy copy = new Taxonomy(live.getName());
    copy.setVocabularies(live.hasVocabularies() ? Lists.newArrayList(live.getVocabularies()) : Lists.newArrayList());
    return copy;
  }

  private Taxonomy getLiveTaxonomy() {
    Taxonomy taxonomy = null;
    switch (getTarget()) {
      case VARIABLE:
        taxonomy = configurationProvider.getVariableTaxonomy();
        break;
      case DATASET:
        taxonomy = configurationProvider.getDatasetTaxonomy();
        break;
      case STUDY:
        taxonomy = configurationProvider.getStudyTaxonomy();
        break;
      case NETWORK:
        taxonomy = configurationProvider.getNetworkTaxonomy();
        break;
    }
    if (taxonomy == null)
      throw new NoSuchElementException("No taxonomy for type: " + getTarget());
    return taxonomy;
  }

  protected void addLocalizedVocabularies(Taxonomy taxonomy, String... fields) {
    Arrays.asList(fields).forEach(f -> {
      taxonomy.addVocabulary(newVocabularyBuilder().name(f).field(f).localized().build());
    });
  }

  protected void addStaticVocabularies(Taxonomy taxonomy, String... fields) {
    Arrays.asList(fields).forEach(f -> {
      taxonomy.addVocabulary(newVocabularyBuilder().name(f).field(f).staticField().build());
    });
  }

  protected void createLocalizedMappingWithAnalyzers(MappingBuilder mapping, String name) {
    createLocalizedMappingWithAnalyzers(mapping, name, false);
  }

  protected void createLocalizedMappingWithAnalyzers(MappingBuilder mapping, String name, boolean sortable) {
    try {
      mapping.startObject(name);
      mapping.startObject("properties");
      Stream.concat(configurationProvider.getLocales().stream(), Stream.of(
          LANGUAGE_TAG_UNDETERMINED)).forEach(locale -> {
            try {
              mapping.startObject(locale);
              createMappingWithAnalyzers(mapping, locale, sortable);
              mapping.endObject();
            } catch (IOException e) {
              log.error("Failed to create localized mappings: '{}'", e);
            }
          });
      mapping.endObject();
      mapping.endObject();
    } catch (IOException e) {
      log.error("Failed to create localized mappings: '{}'", e);
    }
  }

  protected void createMappingWithoutAnalyzer(MappingBuilder mapping, String name) {
    createMappingWithoutAnalyzer(mapping, name, null);
  }

  protected void createMappingWithoutAnalyzer(MappingBuilder mapping, String name, String type) {
    try {
      mapping.startObject(name).field("type", resolveType(type)).endObject();
    } catch (IOException e) {
      log.error("Failed to create localized mappings: '{}'", e);
    }
  }

  protected void createMappingWithAndWithoutAnalyzer(MappingBuilder mapping, String name) {
    createMappingWithAndWithoutAnalyzer(mapping, name, false);
  }

  protected void createMappingWithAndWithoutAnalyzer(MappingBuilder mapping, String name, boolean sortable) {
    try {
      mapping.startObject(name);
      createMappingWithAnalyzers(mapping, name, sortable);
      mapping.endObject();
    } catch (IOException e) {
      log.error("Failed to create localized mappings: '{}'", e);
    }
  }

  protected void createMappingWithAnalyzers(MappingBuilder mapping, String name, boolean sortable) throws IOException {
    mapping
        .field("type", "keyword")
        .startObject("fields")
        .field("analyzed")
        .startObject()
        .field("type", "text")
        .field("analyzer", "mica_index_analyzer")
        .field("search_analyzer", "mica_search_analyzer")
        .endObject();
    if (sortable) {
      // case and accent insensitive sort, see ESIndexer.IndexFieldMappingImpl#isSortable
      mapping.field("sort")
          .startObject()
          .field("type", "keyword")
          .field("normalizer", "lowercase_normalizer")
          .endObject();
    }
    mapping.endObject();
  }

  /**
   * Same as {@link #createMappingWithAnalyzers(MappingBuilder, String, boolean)} but the keyword skips values longer
   * than {@value #FREE_TEXT_IGNORE_ABOVE} characters, so that a long free text cannot fail the document indexing; the
   * analyzed sub-field still indexes it.
   */
  private void createFreeTextMappingWithAnalyzers(MappingBuilder mapping, String name) throws IOException {
    mapping
        .startObject(name)
        .field("type", KEYWORD)
        .field("ignore_above", FREE_TEXT_IGNORE_ABOVE)
        .startObject("fields")
        .startObject("analyzed")
        .field("type", "text")
        .field("analyzer", "mica_index_analyzer")
        .field("search_analyzer", "mica_search_analyzer")
        .endObject()
        .endObject()
        .endObject();
  }

  protected void appendMembershipProperties(MappingBuilder mapping) throws IOException {
    MappingBuilder membershipsMapping = mapping.startObject("memberships").startObject("properties");
    for (String role : configurationProvider.getRoles()) {
      MappingBuilder personMapping = membershipsMapping.startObject(role).startObject("properties") //
          .startObject("person").startObject("properties");
      createMappingWithAndWithoutAnalyzer(personMapping, "lastName");
      createMappingWithAndWithoutAnalyzer(personMapping, "fullName");
      createMappingWithAndWithoutAnalyzer(personMapping, "email");

      MappingBuilder institutionMapping = personMapping.startObject("institution").startObject("properties");
      createLocalizedMappingWithAnalyzers(institutionMapping, "name");
      institutionMapping.endObject().endObject();

      personMapping.endObject().endObject() // person
          .endObject().endObject(); // role
    }
    membershipsMapping.endObject().endObject(); // memberships
  }

  protected void startDynamicTemplate(MappingBuilder mapping) throws IOException {
    mapping.startArray("dynamic_templates").startObject();
  }

  protected void dynamicTemplateExcludeFieldFromSearch(MappingBuilder mapping,
      String name,
      String pattern) throws IOException {
    mapping.startObject(name)
        .field("path_match", pattern)
        .endObject();
  }

  protected void endDynamicTemplate(MappingBuilder mapping) throws IOException {
    mapping.endObject().endArray();
  }

  private void createSchemaMapping(MappingBuilder mapping, SchemaNode schema, boolean root) throws IOException {
    for (SchemaNode node : schema.getChildren()) {
      if (node.getVocabulary() != null) {
        Vocabulary v = node.getVocabulary();
        if (TRUE.equals(v.getAttributeValue(LOCALIZED))) {
          createLocalizedMappingWithAnalyzers(mapping, node.getName(), root && SORTABLE.contains(node.getName()));
        } else if (!v.hasTerms() && TRUE.equals(v.getAttributeValue(STATIC)) && STRING.equalsIgnoreCase(v.getAttributeValue(TYPE))) {
          // free text (such as a person full name), searched through the analyzed sub-field; a static vocabulary without
          // type (such as the dataset study ids) stays a keyword, RQL would otherwise query its analyzed sub-field
          createFreeTextMappingWithAnalyzers(mapping, node.getName());
        } else if (v.hasTerms() || TRUE.equals(v.getAttributeValue(STATIC))) {
          createMappingWithoutAnalyzer(mapping, node.getName(), v.getAttributeValue(TYPE));
        }
      } else {
        mapping.startObject(node.getName()).startObject("properties");
        createSchemaMapping(mapping, node, false);
        mapping.endObject().endObject();
      }
    }
  }

  private String resolveType(String type) {
    if (!Strings.isNullOrEmpty(type)) {
      switch (type.toLowerCase()) {
        case "integer":
          return "long";
        case "decimal":
          return "double";
        case "string":
          return "text";
      }
    }

    return "keyword";
  }

  private void insertInSchema(SchemaNode schema, List<String> path, final Vocabulary vocabulary) {
    final String head = path.get(0);

    if (path.size() == 1) {
      schema.addChild(new SchemaNode(head, vocabulary));
      return;
    }

    insertInSchema(schema.getChild(head).orElseGet(() -> {
      SchemaNode newChild = new SchemaNode(head);
      schema.addChild(newChild);
      return newChild;
    }),
        path.subList(1, path.size()), vocabulary);
  }

  protected void addTaxonomyFields(MappingBuilder mapping, Taxonomy taxonomy, List<String> ignore) throws IOException {
    if (getTarget() != null) {
      SchemaNode root = new SchemaNode();
      taxonomy.getVocabularies().forEach(v -> {
        // ignore applies to the explicit field only: a vocabulary without one (such as the core id) is still mapped
        String field = v.getAttributeValue(FIELD);
        if (field == null || !ignore.contains(field)) {
          String fieldName = field != null ? field : v.getName();
          List<String> path = Lists.newArrayList(fieldName.split("\\."));

          if (TRUE.equals(v.getAttributeValue(LOCALIZED)) && "und".equals(path.get(path.size() - 1))) {
            path.remove(path.size() - 1);
          }

          insertInSchema(root, path, v);
        }
      });

      createSchemaMapping(mapping, root, true);
    }
  }

  protected TaxonomyTarget getTarget() {
    return null;
  }

  protected VocabularyBuilder newVocabularyBuilder() {
    return new VocabularyBuilder();
  }

  private class SchemaNode {
    String name;
    private List<SchemaNode> children = Lists.newArrayList();
    private Vocabulary vocabulary;

    public SchemaNode() {
    }

    public SchemaNode(String name) {
      this.name = name;
    }

    public SchemaNode(String name, Vocabulary vocabulary) {
      this.name = name;
      this.vocabulary = vocabulary;
    }

    public String getName() {
      return name;
    }

    public void setName(String name) {
      this.name = name;
    }

    public Optional<SchemaNode> getChild(String name) {
      return children.stream().filter(c -> c.getName().equals(name)).findFirst();
    }

    public void addChild(SchemaNode node) {
      children.add(node);
    }

    public List<SchemaNode> getChildren() {
      return children;
    }

    public void setChildren(List<SchemaNode> children) {
      this.children = children;
    }

    public Vocabulary getVocabulary() {
      return vocabulary;
    }

    public void setVocabulary(Vocabulary vocabulary) {
      this.vocabulary = vocabulary;
    }
  }

  public class VocabularyBuilder {
    String name;
    Map<String, String> attributes = Maps.newHashMap();

    public VocabularyBuilder name(String name) {
      this.name = name;
      return this;
    }

    public VocabularyBuilder field(String field) {
      attributes.put(FIELD, field);
      return this;
    }

    public VocabularyBuilder staticField() {
      attributes.put(STATIC, TRUE);
      return this;
    }

    public VocabularyBuilder localized() {
      attributes.put(LOCALIZED, TRUE);
      return this;
    }

    public Vocabulary build() {
      Vocabulary v = new Vocabulary();
      v.setName(name);
      v.setAttributes(attributes);
      return v;
    }
  }
}
