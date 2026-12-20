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

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.Test;
import org.obiba.mica.spi.search.ConfigurationProvider;
import org.obiba.opal.core.domain.taxonomy.Taxonomy;
import org.obiba.opal.core.domain.taxonomy.Vocabulary;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.easymock.EasyMock.expect;
import static org.easymock.EasyMock.niceMock;
import static org.easymock.EasyMock.replay;

/**
 * Mappings built from the core taxonomies: the id vocabulary has no field attribute and must still be mapped as a
 * keyword (Mica aggregates on it to join studies and networks), while acronym and name get the sort sub-field.
 */
public class IndexConfigurationMappingTest {

  @Test
  public void test_study_mapping_has_keyword_id_and_sortable_acronym() throws Exception {
    ConfigurationProvider provider = provider(coreTaxonomy("Mica_study"));
    JsonNode mapping = parse(new StudyIndexConfiguration(provider).createMappingProperties().toString());

    assertKeywordId(mapping);
    assertSortable(mapping, "acronym");
    assertSortable(mapping, "name");
  }

  @Test
  public void test_network_mapping_has_keyword_id_and_sortable_acronym() throws Exception {
    ConfigurationProvider provider = provider(coreTaxonomy("Mica_network"));
    JsonNode mapping = parse(new NetworkIndexConfiguration(provider).createMappingProperties().toString());

    assertKeywordId(mapping);
    assertSortable(mapping, "acronym");
    assertSortable(mapping, "name");
  }

  @Test
  public void test_project_mapping_has_sortable_title_only() throws Exception {
    ConfigurationProvider provider = provider(coreTaxonomy("Mica_network"));
    JsonNode mapping = parse(new ProjectIndexConfiguration(provider).createMappingProperties().toString());

    assertKeywordId(mapping);
    assertSortable(mapping, "title");
    assertThat(mapping.at("/properties/summary/properties/en/fields/sort").isMissingNode()).isTrue();
  }

  @Test
  public void test_network_mapping_has_analyzed_member_full_names() throws Exception {
    ConfigurationProvider provider = provider(coreTaxonomy("Mica_network"));
    JsonNode mapping = parse(new NetworkIndexConfiguration(provider).createMappingProperties().toString());

    assertAnalyzedFreeText(mapping, "memberships.investigator.person.fullName");
    assertAnalyzedFreeText(mapping, "memberships.contact.person.fullName");
  }

  @Test
  public void test_study_mapping_has_analyzed_member_full_names() throws Exception {
    ConfigurationProvider provider = provider(coreTaxonomy("Mica_study"));
    JsonNode mapping = parse(new StudyIndexConfiguration(provider).createMappingProperties().toString());

    assertAnalyzedFreeText(mapping, "memberships.investigator.person.fullName");
    assertAnalyzedFreeText(mapping, "memberships.contact.person.fullName");
  }

  /**
   * The study mapping adds a localized name vocabulary, which replaces the configured one (vocabularies are equal by
   * name), and an acronym vocabulary: both go to a copy, the live taxonomy is unchanged, on every mapping creation.
   */
  @Test
  public void test_study_mapping_leaves_live_taxonomy_unchanged() throws Exception {
    Taxonomy live = coreTaxonomy("Mica_study");
    List<Vocabulary> before = Lists.newArrayList(live.getVocabularies());
    StudyIndexConfiguration configuration = new StudyIndexConfiguration(provider(live));

    String first = configuration.createMappingProperties().toString();
    String second = configuration.createMappingProperties().toString();

    assertSameVocabularies(live, before);
    assertThat(live.getVocabulary("name").getAttributeValue("alias")).isEqualTo("name");
    assertThat(second).isEqualTo(first);
  }

  @Test
  public void test_network_mapping_leaves_live_taxonomy_unchanged() throws Exception {
    Taxonomy live = coreTaxonomy("Mica_network");
    List<Vocabulary> before = Lists.newArrayList(live.getVocabularies());
    NetworkIndexConfiguration configuration = new NetworkIndexConfiguration(provider(live));

    String first = configuration.createMappingProperties().toString();
    String second = configuration.createMappingProperties().toString();

    assertSameVocabularies(live, before);
    assertThat(second).isEqualTo(first);
  }

  @Test
  public void test_dataset_mapping_taxonomy_is_a_copy() {
    Taxonomy live = coreTaxonomy("Mica_dataset");
    List<Vocabulary> before = Lists.newArrayList(live.getVocabularies());

    Taxonomy copy = new DatasetIndexConfiguration(provider(live)).getTaxonomy();
    copy.addVocabulary(vocabulary("name", Map.of("localized", "true")));
    copy.addVocabulary(vocabulary("acronym", Map.of("localized", "true")));

    assertThat(copy.getName()).isEqualTo("Mica_dataset");
    assertSameVocabularies(live, before);
  }

  /**
   * The study ids that join datasets to studies are static vocabularies without type: they must stay plain keywords,
   * an analyzed sub-field would make RQL query it instead (in(studyTable.studyId,...) would no longer match).
   */
  @Test
  public void test_dataset_mapping_has_keyword_study_ids() throws Exception {
    ConfigurationProvider provider = provider(coreTaxonomy("Mica_dataset"));
    JsonNode mapping = parse(new DatasetIndexConfiguration(provider).createMappingProperties().toString());

    for (String field : List.of("studyTable.studyId", "studyTables.studyId", "harmonizationTable.studyId",
        "harmonizationTables.studyId")) {
      JsonNode node = mapping.at("/properties/" + field.replace(".", "/properties/"));
      assertThat(node.path("type").asText()).as(field).isEqualTo("keyword");
      assertThat(node.has("fields")).as(field).isFalse();
      assertThat(node.has("ignore_above")).as(field).isFalse();
    }
  }

  /**
   * Same vocabulary instances in the same order: Vocabulary.equals compares names only, so a replaced vocabulary
   * would still be equal.
   */
  private static void assertSameVocabularies(Taxonomy taxonomy, List<Vocabulary> expected) {
    assertThat(taxonomy.getVocabularies()).hasSameSizeAs(expected);
    for (int i = 0; i < expected.size(); i++) {
      assertThat(taxonomy.getVocabularies().get(i)).isSameAs(expected.get(i));
    }
  }

  /**
   * A static string vocabulary without terms is a keyword that skips long values, with an analyzed sub-field that
   * RQL finds the same way as ESIndexer.IndexFieldMappingImpl.isAnalyzed does.
   */
  private static void assertAnalyzedFreeText(JsonNode mapping, String field) {
    JsonNode node = mapping.at("/properties/" + field.replace(".", "/properties/"));
    assertThat(node.path("type").asText()).isEqualTo("keyword");
    assertThat(node.path("ignore_above").asInt()).isEqualTo(256);
    assertThat(node.at("/fields/analyzed/type").asText()).isEqualTo("text");
    assertThat(node.at("/fields/analyzed/analyzer").asText()).isEqualTo("mica_index_analyzer");
    assertThat(node.at("/fields/analyzed/search_analyzer").asText()).isEqualTo("mica_search_analyzer");
  }

  private static void assertKeywordId(JsonNode mapping) {
    assertThat(mapping.at("/properties/id/type").asText()).isEqualTo("keyword");
  }

  private static void assertSortable(JsonNode mapping, String field) {
    assertThat(mapping.at("/properties/" + field + "/properties/en/type").asText()).isEqualTo("keyword");
    assertThat(mapping.at("/properties/" + field + "/properties/en/fields/sort/normalizer").asText())
        .isEqualTo("lowercase_normalizer");
  }

  private static JsonNode parse(String json) throws Exception {
    return new ObjectMapper().readTree(json);
  }

  /**
   * The id, name, investigator and contact vocabularies as in the Mica core taxonomies (mica-study.yml,
   * mica-network.yml).
   */
  private static Taxonomy coreTaxonomy(String name) {
    Taxonomy taxonomy = new Taxonomy(name);
    taxonomy.addVocabulary(vocabulary("id", Map.of("static", "true", "type", "keyword")));
    taxonomy.addVocabulary(vocabulary("name", Map.of("field", "name", "alias", "name", "static", "true",
        "localized", "true", "hidden", "true")));
    taxonomy.addVocabulary(vocabulary("investigator", Map.of("field", "memberships.investigator.person.fullName",
        "alias", "memberships-investigator-person-fullName", "static", "true", "type", "string")));
    taxonomy.addVocabulary(vocabulary("contact", Map.of("field", "memberships.contact.person.fullName",
        "alias", "memberships-contact-person-fullName", "static", "true", "type", "string")));
    return taxonomy;
  }

  private static Vocabulary vocabulary(String name, Map<String, String> attributes) {
    Vocabulary vocabulary = new Vocabulary();
    vocabulary.setName(name);
    vocabulary.setAttributes(Maps.newHashMap(attributes));
    return vocabulary;
  }

  private static ConfigurationProvider provider(Taxonomy taxonomy) {
    ConfigurationProvider provider = niceMock(ConfigurationProvider.class);
    expect(provider.getLocales()).andStubReturn(Lists.newArrayList("en"));
    expect(provider.getRoles()).andStubReturn(Lists.newArrayList("investigator", "contact"));
    expect(provider.getStudyTaxonomy()).andStubReturn(taxonomy);
    expect(provider.getNetworkTaxonomy()).andStubReturn(taxonomy);
    expect(provider.getDatasetTaxonomy()).andStubReturn(taxonomy);
    replay(provider);
    return provider;
  }
}
