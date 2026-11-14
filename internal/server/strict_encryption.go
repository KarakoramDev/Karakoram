// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package server

import (
	"context"
	"net/http"

	"github.com/KarakoramDev/Karakoram/internal/api"
)

func (s *Server) ListKMSProviders(ctx context.Context, r api.ListKMSProvidersRequestObject) (api.ListKMSProvidersResponseObject, error) {
	return s.handle(ctx, "ListKMSProviders", input{}), nil
}
func (r response) VisitListKMSProvidersResponse(w http.ResponseWriter) error { return r.write(w) }
func (s *Server) CreateKMSProvider(ctx context.Context, r api.CreateKMSProviderRequestObject) (api.CreateKMSProviderResponseObject, error) {
	return s.handle(ctx, "CreateKMSProvider", input{Body: r.Body}), nil
}
func (r response) VisitCreateKMSProviderResponse(w http.ResponseWriter) error { return r.write(w) }
func (s *Server) GetKMSProvider(ctx context.Context, r api.GetKMSProviderRequestObject) (api.GetKMSProviderResponseObject, error) {
	return s.handle(ctx, "GetKMSProvider", input{Name: r.Kms}), nil
}
func (r response) VisitGetKMSProviderResponse(w http.ResponseWriter) error { return r.write(w) }
func (s *Server) UpdateKMSProvider(ctx context.Context, r api.UpdateKMSProviderRequestObject) (api.UpdateKMSProviderResponseObject, error) {
	return s.handle(ctx, "UpdateKMSProvider", input{Name: r.Kms, Body: r.Body}), nil
}
func (r response) VisitUpdateKMSProviderResponse(w http.ResponseWriter) error { return r.write(w) }
func (s *Server) DeleteKMSProvider(ctx context.Context, r api.DeleteKMSProviderRequestObject) (api.DeleteKMSProviderResponseObject, error) {
	return s.handle(ctx, "DeleteKMSProvider", input{Name: r.Kms}), nil
}
func (r response) VisitDeleteKMSProviderResponse(w http.ResponseWriter) error { return r.write(w) }
func (s *Server) VerifyKMSProvider(ctx context.Context, r api.VerifyKMSProviderRequestObject) (api.VerifyKMSProviderResponseObject, error) {
	return s.handle(ctx, "VerifyKMSProvider", input{Name: r.Kms, Body: r.Body}), nil
}
func (r response) VisitVerifyKMSProviderResponse(w http.ResponseWriter) error { return r.write(w) }
func (s *Server) UnlockCluster(ctx context.Context, r api.UnlockClusterRequestObject) (api.UnlockClusterResponseObject, error) {
	return s.handle(ctx, "UnlockCluster", input{Cluster: r.Cluster, Body: r.Body}), nil
}
func (r response) VisitUnlockClusterResponse(w http.ResponseWriter) error { return r.write(w) }
func (s *Server) RotateClusterEncryption(ctx context.Context, r api.RotateClusterEncryptionRequestObject) (api.RotateClusterEncryptionResponseObject, error) {
	return s.handle(ctx, "RotateClusterEncryption", input{Cluster: r.Cluster, Body: r.Body}), nil
}
func (r response) VisitRotateClusterEncryptionResponse(w http.ResponseWriter) error {
	return r.write(w)
}
