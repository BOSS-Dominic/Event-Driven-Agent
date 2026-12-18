package toolservice

import (
	"context"
	"fmt"
	"math"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	toolsv1 "github.com/BOSS-Dominic/Event-Driven-Agent/gen/go/edap/tools/v1"
)

// CalculateCapacity is a deterministic capacity-planning tool. It applies the
// assumptions supplied by the caller (benchmark numbers are expected to come
// from the RAG runbooks) and returns a replica recommendation plus the formula
// used, so the agent can cite the calculation as evidence.
func (s *Service) CalculateCapacity(ctx context.Context, req *toolsv1.CalculateCapacityRequest) (*toolsv1.CalculateCapacityResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, status.FromContextError(err).Err()
	}

	targetQPS := req.GetTargetQps()
	tokensPerRequest := req.GetTokensPerRequest()
	perReplicaTPS := req.GetPerReplicaTokensPerSecond()
	headroom := req.GetHeadroomPercent()
	kvNeeded := req.GetKvCacheGbNeeded()
	kvPerReplica := req.GetKvCacheGbPerReplica()

	if targetQPS <= 0 {
		return nil, status.Error(codes.InvalidArgument, "target_qps must be greater than 0")
	}
	if tokensPerRequest <= 0 {
		return nil, status.Error(codes.InvalidArgument, "tokens_per_request must be greater than 0")
	}
	if perReplicaTPS <= 0 {
		return nil, status.Error(codes.InvalidArgument, "per_replica_tokens_per_second must be greater than 0")
	}
	if headroom < 0 {
		return nil, status.Error(codes.InvalidArgument, "headroom_percent must not be negative")
	}
	if kvNeeded < 0 || kvPerReplica < 0 {
		return nil, status.Error(codes.InvalidArgument, "kv cache sizes must not be negative")
	}
	if kvNeeded > 0 && kvPerReplica <= 0 {
		return nil, status.Error(codes.InvalidArgument, "kv_cache_gb_per_replica must be greater than 0 when kv_cache_gb_needed is set")
	}

	requiredTPS := targetQPS * tokensPerRequest
	withHeadroom := requiredTPS * (1 + headroom/100)
	replicas := int(math.Ceil(withHeadroom / perReplicaTPS))
	if replicas < 1 {
		replicas = 1
	}

	reasons := []string{
		fmt.Sprintf("required throughput = %.2f QPS x %.2f tokens/request = %.2f tokens/s", targetQPS, tokensPerRequest, requiredTPS),
		fmt.Sprintf("with %.1f%% headroom = %.2f tokens/s; one replica sustains %.2f tokens/s -> %d replica(s)", headroom, withHeadroom, perReplicaTPS, replicas),
	}

	if kvNeeded > 0 {
		kvReplicas := int(math.Ceil(kvNeeded / kvPerReplica))
		if kvReplicas < 1 {
			kvReplicas = 1
		}
		reasons = append(reasons, fmt.Sprintf("KV-cache constraint: %.2f GB needed / %.2f GB per replica -> %d replica(s)", kvNeeded, kvPerReplica, kvReplicas))
		if kvReplicas > replicas {
			replicas = kvReplicas
		}
	}

	if current := req.GetCurrentReplicas(); current > 0 {
		if int(current) < replicas {
			reasons = append(reasons, fmt.Sprintf("current replicas %d is below the recommendation (%d); scale up", current, replicas))
		} else if int(current) > replicas {
			reasons = append(reasons, fmt.Sprintf("current replicas %d already exceeds the recommendation (%d); headroom may be recovered", current, replicas))
		} else {
			reasons = append(reasons, fmt.Sprintf("current replicas %d already matches the recommendation", current))
		}
	}

	return &toolsv1.CalculateCapacityResponse{
		RecommendedReplicas:     int32(replicas),
		Explanation:             strings.Join(reasons, "; "),
		RequiredTokensPerSecond: requiredTPS,
	}, nil
}
