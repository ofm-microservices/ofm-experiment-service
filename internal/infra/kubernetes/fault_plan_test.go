package kubernetes

import "testing"

func TestMixedFaultPlanInjectsAcrossServicesAndStopsSelectedTarget(t *testing.T) {
	plan := resolveFaultPlan("mixed", "gig-service")
	if plan.InjectionTarget != "*" {
		t.Fatalf("mixed error injection target = %q, want *", plan.InjectionTarget)
	}
	if plan.OutageTarget != "gig-service" {
		t.Fatalf("mixed outage target = %q, want gig-service", plan.OutageTarget)
	}
}

func TestMixedFaultPlanDefaultsOutageTargetToGigService(t *testing.T) {
	plan := resolveFaultPlan("mixed", "*")
	if plan.InjectionTarget != "*" || plan.OutageTarget != "gig-service" {
		t.Fatalf("mixed default plan = %#v, want injection * and outage gig-service", plan)
	}
}

func TestRequestFaultPlanDoesNotScaleServiceDown(t *testing.T) {
	plan := resolveFaultPlan("error", "gig-service")
	if plan.InjectionTarget != "gig-service" {
		t.Fatalf("error injection target = %q, want gig-service", plan.InjectionTarget)
	}
	if plan.OutageTarget != "" {
		t.Fatalf("request-level error profile unexpectedly stops %q", plan.OutageTarget)
	}
}

func TestShouldCreateUsersBeforeApplyingServiceOutages(t *testing.T) {
	for _, tc := range []struct {
		target string
		want   bool
	}{{"gig-service", true}, {"user-service", true}, {"user", true}, {"chat-service", true}, {"", true}} {
		if got := shouldCreateUsers(tc.target); got != tc.want {
			t.Errorf("shouldCreateUsers(%q) = %v, want %v", tc.target, got, tc.want)
		}
	}
}

func TestIdentityOutageRequiresSetupGate(t *testing.T) {
	for _, target := range []string{"user-service", "user"} {
		if !requiresIdentitySetupGate(target) {
			t.Errorf("requiresIdentitySetupGate(%q) = false, want true", target)
		}
	}
	for _, target := range []string{"gig-service", "chat-service", ""} {
		if requiresIdentitySetupGate(target) {
			t.Errorf("requiresIdentitySetupGate(%q) = true, want false", target)
		}
	}
}
