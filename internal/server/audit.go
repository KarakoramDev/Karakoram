// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package server

import (
	"context"
	"fmt"
	"strings"

	"github.com/KarakoramDev/Karakoram/internal/api"
	"github.com/KarakoramDev/Karakoram/internal/domain"
	"github.com/KarakoramDev/Karakoram/internal/store"
)

// auditAction records identifiers and explicitly selected options, never request
// bodies or responses: both may contain passwords, tokens or private keys.
func (s *Server) auditAction(ctx context.Context, name string, in input, result response) error {
	if strings.HasPrefix(name, "DryRun") {
		return nil
	}
	rule, exists := api.OperationRBAC[operationID(name)]
	if !exists || rule.Public || name == "Logout" || name == "RefreshSession" || (rule.Action == "read" && name != "GetClusterConnection" && name != "GetSupabaseCredentials" && name != "RevealOpenBaoUnsealKeys" && name != "IssueTemporalClientCertificate") {
		return nil
	}
	if result.status >= 300 {
		return nil
	}
	p := principal(ctx)
	if p == nil {
		return nil
	}
	e := domain.Event{Cluster: in.Cluster, Resource: rule.Resource, Actor: store.Actor(ctx), Type: "Normal", Reason: name + "Succeeded"}
	if in.Cluster != "" || rule.Resource == "clusters" || rule.Resource == "backup-storages" {
		e.Namespace = domain.NormalizedNamespace(namespaceFilter(ctx))
	}
	e.Target = in.Cluster
	if op, ok := result.body.(api.Operation); ok {
		e.Operation = op.Id
	}
	switch name {
	case "UnlockCluster":
		e.Reason = "ClusterUnlockRequested"
	case "RotateClusterEncryption":
		e.Reason = "EncryptionKeyRotationRequested"
	case "CreateKMSProvider", "UpdateKMSProvider", "DeleteKMSProvider", "VerifyKMSProvider":
		e.Namespace = domain.NormalizedNamespace(namespaceFilter(ctx))
		e.Target = in.Name
		if name == "CreateKMSProvider" {
			e.Target = in.Body.(*api.KMSProviderInput).Name
		}
	case "RevealOpenBaoUnsealKeys":
		e.Reason = "OpenBaoUnsealKeysRevealed"
	case "CreateOpenBaoDatabaseConnection":
		e.Target = in.Cluster + "/" + in.Body.(*api.OpenBaoDatabaseConnectionWrite).Name
	case "DeleteOpenBaoDatabaseConnection":
		e.Target = in.Cluster + "/" + in.Name
	case "IssueTemporalClientCertificate":
		e.Reason = "TemporalClientCertificateIssued"
	case "SetTemporalUIOIDCClientSecret":
		e.Reason = "TemporalUIOIDCClientSecretUpdated"
	case "DeleteTemporalNamespace":
		e.Resource = "temporal-namespaces"
		e.Target = in.Cluster + "/" + in.Name
	case "UpdateAgentRolloutSettings":
		e.Target = "agent-rollout"
	case "UpdateControlPlaneBackupPolicy":
		e.Target = "control-plane-backup-policy"
	case "CreateControlPlaneBackup":
		if b, ok := result.body.(api.ControlPlaneBackup); ok {
			e.Target = b.Id
		}
	case "CreateNotificationChannel":
		e.Target = in.Body.(*api.NotificationChannel).Name
	case "ReplaceNotificationChannel", "DeleteNotificationChannel", "TestNotificationChannel":
		e.Target = in.Name
	case "GetSupabaseCredentials":
		e.Reason = "SupabaseCredentialsRevealed"
	case "PutSupabaseFunction", "DeleteSupabaseFunction":
		e.Resource = "supabase-functions"
		e.Target = in.Cluster + "/" + in.Name
	case "SetSupabaseSMTPPassword":
		e.Reason = "SupabaseSMTPPasswordUpdated"
	case "CreateElasticUser":
		e.Target = in.Cluster + "/" + in.Body.(*api.ElasticUserCreate).Username
	case "UpdateElasticUser", "DeleteElasticUser":
		e.Target = in.Cluster + "/" + in.Username
	case "CreateElasticRole":
		e.Target = in.Cluster + "/" + in.Body.(*api.ElasticRoleInput).Name
	case "UpdateElasticRole", "DeleteElasticRole":
		e.Target = in.Cluster + "/" + in.Role
	case "CreateElasticAPIKey":
		if k, ok := result.body.(api.ElasticAPIKeyCreated); ok {
			e.Target = in.Cluster + "/" + k.Id
		}
	case "InvalidateElasticAPIKey":
		e.Target = in.Cluster + "/" + in.Token
	case "CreateCluster":
		b := in.Body.(*api.CreateClusterRequest)
		e.Cluster, e.Target, e.Reason = b.Name, b.Name, "ClusterCreateRequested"
		if b.Spec.DataSource != nil {
			e.Reason = "ClusterCloneRequested"
		}
	case "ReplaceCluster", "PatchCluster", "RetryClusterDeployments":
		// The desired-state transaction already persisted this event with its
		// pre-write snapshot; only publish after that transaction committed.
		if result.auditEvent != nil {
			s.Hub.Publish(*result.auditEvent)
		}
		return nil
	case "DeleteCluster":
		e.Reason = "ClusterDeleteRequested"
		q := request(ctx).URL.Query()
		e.Message = fmt.Sprintf("Cluster deletion requested for %s (keepVolumes=%t, keepBackups=%t)", in.Cluster, q.Get("keepVolumes") == "true", q.Get("keepBackups") == "true")
	case "ResumeCluster", "RestartCluster", "RebalancePostgres", "RotateClusterTLS", "ReplaceClusterMember", "MoveClusterMember", "UpgradeClusterAgents", "CreateBackupDrill", "RotateSystemUser", "RaiseClusterFCV", "CreateBackup", "DeleteBackup", "CreateRestore":
		e.Reason = strings.TrimSuffix(name, "Cluster") + "Requested"
	case "GetClusterConnection":
		e.Reason = "ConnectionCredentialsRevealed"
	case "CreateNamespace":
		e.Namespace = in.Body.(*api.CreateNamespaceJSONRequestBody).Name
		e.Target, e.Reason = e.Namespace, "NamespaceCreated"
	case "UpdateNamespace", "RotateNamespaceToken", "ValidateNamespace", "DeleteNamespace":
		e.Namespace, e.Target = in.Namespace, in.Namespace
		switch name {
		case "UpdateNamespace":
			e.Reason = "NamespaceUpdated"
		case "RotateNamespaceToken":
			e.Reason = "NamespaceTokenRotated"
		case "ValidateNamespace":
			e.Reason = "NamespaceValidated"
			if n, ok := result.body.(api.Namespace); ok && !n.Token.Valid {
				e.Reason = "NamespaceValidationFailed"
			}
		case "DeleteNamespace":
			e.Reason = "NamespaceDeleting"
		}
	case "CreateAccount":
		e.Target = in.Body.(*api.CreateAccountRequest).Name
	case "ReplaceAccount", "DeleteAccount", "ResetAccountPassword":
		e.Target = in.Account
	case "ChangePassword":
		e.Target = p.Account
	case "CreateAPIToken":
		if b, ok := result.body.(api.CreatedAPIToken); ok {
			e.Target = b.Token.Id
		}
	case "ReplaceAPIToken", "DeleteAPIToken":
		e.Target = in.Token
	case "CreateBackupStorage":
		e.Target = in.Body.(*api.CreateBackupStorageRequest).Name
	case "ReplaceBackupStorage", "DeleteBackupStorage", "VerifyBackupStorage":
		e.Target = in.Storage
	case "ReplaceRBACPolicy":
		e.Target = "policy"
	case "ReplaceSettings":
		e.Target = "oidc"
	case "CreateMySQLUser":
		e.Target = in.Cluster + "/" + in.Body.(*api.MySQLUserWrite).Name
	case "PatchMySQLUser", "DeleteMySQLUser", "RotateMySQLUserPassword", "DiscardMySQLUserOldPassword":
		e.Target = in.Cluster + "/" + in.User
	case "CreateMySQLDatabase":
		e.Target = in.Cluster + "/" + in.Body.(*api.MySQLDatabaseWrite).Name
	case "DeleteMySQLDatabase":
		e.Target = in.Cluster + "/" + in.Database
	case "GrantMySQLPrivileges", "RevokeMySQLPrivileges":
		body := in.Body.(*api.MySQLGrant)
		e.Target = in.Cluster + "/" + body.Database + "/" + body.User
	case "CreateNeo4jUser":
		e.Target = in.Cluster + "/" + in.Body.(*api.Neo4jUserCreate).Name
	case "DeleteNeo4jUser", "SetNeo4jUserPassword":
		e.Target = in.Cluster + "/" + in.User
	case "CreatePostgresRole", "UpdatePostgresRole":
		e.Target = in.Cluster + "/" + in.Body.(*api.PostgresRoleWrite).Name
	case "PatchPostgresRole", "DeletePostgresRole", "RotatePostgresRolePassword":
		e.Target = in.Cluster + "/" + in.Role
	case "RotatePostgresBinding":
		e.Target = in.Cluster + "/" + in.Name
	case "CreatePostgresDatabase":
		e.Target = in.Cluster + "/" + in.Body.(*api.PostgresDatabase).Name
	case "DeletePostgresDatabase":
		e.Target = in.Cluster + "/" + in.Database
	case "GrantPostgresPrivileges", "RevokePostgresPrivileges":
		body := in.Body.(*api.PostgresGrant)
		e.Target = in.Cluster + "/" + body.Database + "/" + body.Role
	case "CreateDatabaseUser":
		b := in.Body.(*api.CreateDatabaseUserRequest)
		e.Target = in.Cluster + "/" + b.Database + "/" + b.Username
	case "ReplaceDatabaseUser", "DeleteDatabaseUser":
		e.Target = in.Cluster + "/" + in.Database + "/" + in.Username
	case "CreateDatabaseRole":
		b := in.Body.(*api.DatabaseRole)
		e.Target = in.Cluster + "/" + b.Database + "/" + b.Name
	case "ReplaceDatabaseRole", "DeleteDatabaseRole":
		e.Target = in.Cluster + "/" + in.Database + "/" + in.Role
	case "CreateWeaviateUser", "UpdateWeaviateUser", "DeleteWeaviateUser", "RotateWeaviateUserKey":
		e.Resource = "weaviate-users"
		user := in.Name
		if body, ok := in.Body.(*api.WeaviateUserCreate); ok {
			user = body.Name
		}
		e.Target = in.Cluster + "/" + user
	case "CreateWeaviateRole", "UpdateWeaviateRole", "DeleteWeaviateRole":
		e.Resource = "weaviate-roles"
		role := in.Name
		if body, ok := in.Body.(*api.WeaviateRole); ok {
			role = body.Name
		}
		e.Target = in.Cluster + "/" + role
	case "CreateRabbitMQVhost", "ReplaceRabbitMQVhost", "DeleteRabbitMQVhost":
		e.Resource = "rabbitmq-vhosts"
		vhost := in.Name
		if body, ok := in.Body.(*api.RabbitMQVhost); ok {
			vhost = body.Name
		}
		e.Target = in.Cluster + "/" + vhost
	case "CreateRabbitMQUser", "ReplaceRabbitMQUser", "DeleteRabbitMQUser":
		e.Resource = "rabbitmq-users"
		user := in.Name
		if body, ok := in.Body.(*api.RabbitMQUserWrite); ok {
			user = body.Name
		}
		e.Target = in.Cluster + "/" + user
	case "CreateRabbitMQPermission", "ReplaceRabbitMQPermission", "DeleteRabbitMQPermission":
		e.Resource = "rabbitmq-permissions"
		vhost, user := in.Vhost, in.User
		if body, ok := in.Body.(*api.RabbitMQPermission); ok {
			vhost, user = body.Vhost, body.User
		}
		e.Target = in.Cluster + "/" + vhost + "/" + user
	case "CreateRabbitMQTopicPermission", "ReplaceRabbitMQTopicPermission", "DeleteRabbitMQTopicPermission":
		e.Resource = "rabbitmq-topic-permissions"
		vhost, user := in.Vhost, in.User
		if body, ok := in.Body.(*api.RabbitMQTopicPermission); ok {
			vhost, user = body.Vhost, body.User
		}
		e.Target = in.Cluster + "/" + vhost + "/" + user
	case "CreateRabbitMQPolicy", "ReplaceRabbitMQPolicy", "DeleteRabbitMQPolicy",
		"CreateRabbitMQOperatorPolicy", "ReplaceRabbitMQOperatorPolicy", "DeleteRabbitMQOperatorPolicy":
		e.Resource = "rabbitmq-policies"
		if strings.Contains(name, "OperatorPolicy") {
			e.Resource = "rabbitmq-operator-policies"
		}
		vhost, policy := in.Vhost, in.Name
		if body, ok := in.Body.(*api.RabbitMQPolicy); ok {
			vhost, policy = body.Vhost, body.Name
		}
		e.Target = in.Cluster + "/" + vhost + "/" + policy
	}
	if in.Member != "" {
		e.Target += "/" + in.Member
	}
	if in.User != "" && !strings.Contains(name, "RabbitMQ") {
		e.Target += "/" + in.User
	}
	if in.Backup != "" {
		e.Target += "/" + in.Backup
	}
	if name == "CreateBackup" {
		e.Target += "/" + in.Body.(*api.CreateBackupRequest).Name
	}
	if name == "CreateRestore" {
		e.Target += "/" + in.Body.(*api.CreateRestoreRequest).Name
	}
	if name == "RaiseClusterFCV" {
		e.Message = "Feature compatibility version " + in.Body.(*api.RaiseFCVRequest).Version + " requested for " + in.Cluster
	}
	if e.Message == "" {
		e.Message = e.Reason + " for " + e.Target
	}
	return s.recordAudit(ctx, e)
}

func (s *Server) recordAudit(ctx context.Context, e domain.Event) error {
	if err := s.Store.AppendEvent(ctx, &e); err != nil {
		return err
	}
	s.Hub.Publish(e)
	return nil
}
