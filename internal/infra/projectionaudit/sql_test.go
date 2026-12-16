package projectionaudit

import (
	"strings"
	"testing"
)

func TestAuditServiceEnvName(t *testing.T) {
	tests := map[string]string{
		"user_service":      "USER",
		"auth_service":      "AUTH",
		"registration_saga": "REGISTRATION",
		"gig_service":       "GIG",
		"file_service":      "FILE",
		"order_service":     "ORDER",
		"chat_service":      "CHAT",
		"review_service":    "REVIEW",
		"payment_service":   "PAYMENT",
		"order_saga":        "ORDER_SAGA",
	}
	for sourceDB, want := range tests {
		if got := auditServiceEnvName(sourceDB); got != want {
			t.Errorf("auditServiceEnvName(%q) = %q, want %q", sourceDB, got, want)
		}
	}
}

func TestGigQuestionAuditCountsFallbackGigIdentityAlias(t *testing.T) {
	var question entitySpec
	for _, spec := range sqlEntities {
		if spec.name == "gig_question" {
			question = spec
			break
		}
	}
	if question.name == "" {
		t.Fatal("gig_question audit spec is missing")
	}
	query := projectionCountQuery(question, "count(distinct m.uuid_id)")
	want := "m.entity_type IN ($1,$3)"
	if !strings.Contains(query, want) {
		t.Fatalf("question projection query does not include fallback identity alias %q: %s", want, query)
	}
	if question.projectionAliasType != "gig" {
		t.Fatalf("question projection alias = %q, want gig", question.projectionAliasType)
	}
}

func TestOrderQuestionChildAuditsIncludeLegacyGigQuestionIdentityAlias(t *testing.T) {
	for _, name := range []string{"order_question_snapshot", "order_requirement_answer"} {
		t.Run(name, func(t *testing.T) {
			var spec entitySpec
			for _, candidate := range sqlEntities {
				if candidate.name == name {
					spec = candidate
					break
				}
			}
			if spec.name == "" {
				t.Fatal("audit spec is missing")
			}
			if spec.sourceIDColumn != "question_id" {
				t.Errorf("source identity column = %q, want question_id", spec.sourceIDColumn)
			}
			if spec.mappingType != "question" {
				t.Errorf("mapping identity type = %q, want question", spec.mappingType)
			}
			if spec.projectionAliasType != "gig" {
				t.Errorf("projection identity alias = %q, want gig", spec.projectionAliasType)
			}
			if name == "order_question_snapshot" {
				query := compositeProjectionCountQuery(spec)
				if spec.projectionParentIDColumn != "order_id" || spec.projectionChildIDColumn != "question_id" {
					t.Errorf("snapshot identity = (%q, %q), want (order_id, question_id)", spec.projectionParentIDColumn, spec.projectionChildIDColumn)
				}
				for _, part := range []string{"count(*)", "t.order_id=parent_map.legacy_id", "t.question_id=child_map.legacy_id", "child_map.entity_type IN ($3,$4)", "parent_map.uuid_id::text || ':' || child_map.uuid_id::text"} {
					if !strings.Contains(query, part) {
						t.Errorf("composite projection query lacks %q: %s", part, query)
					}
				}
				if spec.projectionDistinct {
					t.Errorf("snapshot projection must count composite rows rather than distinct question mappings")
				}
			}
			if name == "order_requirement_answer" {
				query := projectionCountQuery(spec, "count(distinct m.uuid_id)")
				if !strings.Contains(query, "t.question_id = m.legacy_id") {
					t.Errorf("projection query joins the wrong child identity: %s", query)
				}
				if !spec.projectionDistinct || !strings.Contains(query, "m.entity_type IN ($1,$3)") {
					t.Errorf("requirement answers must count distinct UUIDs through both mapping aliases: %s", query)
				}
			}
		})
	}
}
