package kubernetes

import "strings"

type faultPlan struct {
	InjectionTarget string
	OutageTarget    string
}

func resolveFaultPlan(profile, target string) faultPlan {
	profile = strings.ToLower(strings.TrimSpace(profile))
	target = strings.ToLower(strings.TrimSpace(target))
	if target == "" {
		target = "*"
	}
	if profile == "mixed" {
		if target == "*" {
			target = "gig-service"
		}
		return faultPlan{InjectionTarget: "*", OutageTarget: target}
	}
	if profile == "service-down" {
		return faultPlan{InjectionTarget: target, OutageTarget: target}
	}
	return faultPlan{InjectionTarget: target}
}

func shouldCreateUsers(outageTarget string) bool {
	return true
}

func requiresIdentitySetupGate(outageTarget string) bool {
	target := strings.ToLower(strings.TrimSpace(outageTarget))
	return target == "user-service" || target == "user"
}
