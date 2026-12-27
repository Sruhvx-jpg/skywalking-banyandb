// Licensed to Apache Software Foundation (ASF) under one or more contributor
// license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright
// ownership. Apache Software Foundation (ASF) licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may
// not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package cmd

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/go-resty/resty/v2"
	"github.com/google/uuid"
	"github.com/spf13/cobra"
	"github.com/spf13/viper"
	stpb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	"github.com/apache/skywalking-banyandb/api/validate"
	"github.com/apache/skywalking-banyandb/pkg/fs/remote"
	remoteaws "github.com/apache/skywalking-banyandb/pkg/fs/remote/aws"
	remoteconfig "github.com/apache/skywalking-banyandb/pkg/fs/remote/config"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/schema/mirror"
	"github.com/apache/skywalking-banyandb/pkg/version"
)

var (
	restoreProtoMarshaler   = protojson.MarshalOptions{UseProtoNames: true}
	restoreProtoUnmarshaler = protojson.UnmarshalOptions{DiscardUnknown: true}
)

type restoreOptions struct {
	provider         string
	target           string
	prefix           string
	group            string
	s3Endpoint       string
	s3ConfigFile     string
	s3CredentialFile string
	s3Profile        string
	s3UsePathStyle   bool
	dryRun           bool
}

type restoreRemoteResult struct {
	Groups []restoreGroupResult `json:"groups"`
	DryRun bool                 `json:"dry_run"`
}

type restoreGroupResult struct {
	Group             string   `json:"group"`
	Catalog           string   `json:"catalog"`
	IndexRules        []string `json:"index_rules,omitempty"`
	Measures          []string `json:"measures,omitempty"`
	Streams           []string `json:"streams,omitempty"`
	Traces            []string `json:"traces,omitempty"`
	TopNAggregations  []string `json:"top_n_aggregations,omitempty"`
	IndexRuleBindings []string `json:"index_rule_bindings,omitempty"`
	Revision          int64    `json:"revision"`
	Resources         int      `json:"resources"`
	Created           int      `json:"created,omitempty"`
	Updated           int      `json:"updated,omitempty"`
	Skipped           int      `json:"skipped,omitempty"`
}

type restoreAction string

const (
	restoreActionCreated restoreAction = "created"
	restoreActionUpdated restoreAction = "updated"
	restoreActionSkipped restoreAction = "skipped"
)

func isRestoreCommand(c *cobra.Command) bool {
	for ; c != nil && c.HasParent(); c = c.Parent() {
		if c.Name() == "restore" && !c.Parent().HasParent() {
			return true
		}
	}
	return false
}

func newRestoreCmd() *cobra.Command {
	restoreCmd := &cobra.Command{
		Use:     "restore",
		Version: version.Build(),
		Short:   "Disaster recovery operations",
	}
	restoreCmd.AddCommand(newRestoreFromRemoteCmd())
	return restoreCmd
}

func newRestoreFromRemoteCmd() *cobra.Command {
	var opts restoreOptions
	fromRemoteCmd := &cobra.Command{
		Use:          "from-remote",
		Version:      version.Build(),
		Short:        "Restore cluster schemas from remote object storage",
		Args:         cobra.NoArgs,
		SilenceUsage: true,
		RunE: func(cmd *cobra.Command, _ []string) error {
			ctx := cmd.Context()
			if ctx == nil {
				ctx = context.Background()
			}
			addr := resolveRestoreAddr(cmd)
			res, err := executeRestoreFromRemote(ctx, opts, addr)
			if err != nil {
				return err
			}
			encoded, err := json.MarshalIndent(res, "", "  ")
			if err != nil {
				return fmt.Errorf("marshal restore result: %w", err)
			}
			_, err = fmt.Fprintf(cmd.OutOrStdout(), "%s\n", encoded)
			return err
		},
	}
	fromRemoteCmd.Flags().StringVar(&opts.provider, "provider", "s3", "Remote object storage provider (s3)")
	fromRemoteCmd.Flags().StringVar(&opts.target, "target", "", "Remote bucket name (required)")
	fromRemoteCmd.Flags().StringVar(&opts.prefix, "prefix", "", "Optional cluster/bucket key prefix")
	fromRemoteCmd.Flags().StringVarP(&opts.group, "group", "g", "", "Restore only the specified group (empty restores all mirrored groups)")
	fromRemoteCmd.Flags().StringVar(&opts.s3Endpoint, "s3-endpoint", "", "Custom S3-compatible endpoint URL (e.g. MinIO or Ceph)")
	fromRemoteCmd.Flags().BoolVar(&opts.s3UsePathStyle, "s3-use-path-style", false, "Use path-style S3 addressing")
	fromRemoteCmd.Flags().StringVar(&opts.s3ConfigFile, "s3-config-file", "", "Path to AWS shared config file")
	fromRemoteCmd.Flags().StringVar(&opts.s3CredentialFile, "s3-credential-file", "", "Path to AWS shared credentials file")
	fromRemoteCmd.Flags().StringVar(&opts.s3Profile, "s3-profile", "", "AWS shared config/credentials profile name")
	fromRemoteCmd.Flags().BoolVar(&opts.dryRun, "dry-run", false, "Discover and decode remote schema snapshots without writing to BanyanDB")
	bindTLSRelatedFlag(fromRemoteCmd)
	return fromRemoteCmd
}

func resolveRestoreAddr(cmd *cobra.Command) string {
	addr, err := cmd.Flags().GetString("addr")
	if err == nil && strings.TrimSpace(addr) != "" {
		return strings.TrimRight(strings.TrimSpace(addr), "/")
	}
	return strings.TrimRight(strings.TrimSpace(viper.GetString("addr")), "/")
}

func validateRestoreOptions(opts *restoreOptions) error {
	opts.provider = strings.ToLower(strings.TrimSpace(opts.provider))
	if opts.provider == "" {
		opts.provider = "s3"
	}
	if opts.provider != "s3" {
		return fmt.Errorf("unsupported provider %q: only \"s3\" is supported", opts.provider)
	}
	opts.target = strings.TrimSpace(opts.target)
	if opts.target == "" {
		return fmt.Errorf("--target is required")
	}
	opts.prefix = strings.Trim(strings.TrimSpace(opts.prefix), "/")
	opts.group = strings.TrimSpace(opts.group)
	return nil
}

func openRestoreRemoteFS(ctx context.Context, opts restoreOptions) (remote.FS, error) {
	targetPath := opts.target
	if opts.prefix != "" {
		targetPath = strings.Trim(opts.target, "/") + "/" + opts.prefix
	}
	fsCfg := &remoteconfig.FsConfig{
		Provider: opts.provider,
		S3: &remoteconfig.S3Config{
			Endpoint:             opts.s3Endpoint,
			UsePathStyle:         opts.s3UsePathStyle,
			S3ConfigFilePath:     opts.s3ConfigFile,
			S3CredentialFilePath: opts.s3CredentialFile,
			S3ProfileName:        opts.s3Profile,
		},
	}
	return remoteaws.NewFSWithContext(ctx, targetPath, fsCfg)
}

func newRestoreHTTPClient(isTLS, skipVerify bool, certPath string) (*resty.Client, error) {
	client := resty.New().SetTimeout(30 * time.Second)
	if isTLS {
		tlsCfg := &tls.Config{
			// #nosec G402
			InsecureSkipVerify: skipVerify,
		}
		if certPath != "" {
			pemData, err := os.ReadFile(certPath)
			if err != nil {
				return nil, fmt.Errorf("read TLS certificate %q: %w", certPath, err)
			}
			certPool := x509.NewCertPool()
			if !certPool.AppendCertsFromPEM(pemData) {
				return nil, errors.New("failed to add server's certificate")
			}
			tlsCfg.RootCAs = certPool
		}
		client.SetTLSClientConfig(tlsCfg)
	}
	if authHeader := getAuthHeader(); authHeader != "" {
		client.SetHeader("Authorization", authHeader)
	}
	client.SetHeader("Content-Type", "application/json")
	return client, nil
}

func executeRestoreFromRemote(ctx context.Context, opts restoreOptions, addr string) (*restoreRemoteResult, error) {
	if err := validateRestoreOptions(&opts); err != nil {
		return nil, err
	}
	rfs, err := openRestoreRemoteFS(ctx, opts)
	if err != nil {
		return nil, fmt.Errorf("open remote storage: %w", err)
	}
	defer func() { _ = rfs.Close() }()

	refs, err := mirror.DiscoverSchemaGroups(ctx, rfs)
	if err != nil {
		return nil, err
	}
	if opts.group != "" {
		var filtered []mirror.GroupRef
		for _, ref := range refs {
			if ref.GroupName == opts.group {
				filtered = append(filtered, ref)
			}
		}
		if len(filtered) == 0 {
			return nil, fmt.Errorf("group %q not found in remote storage", opts.group)
		}
		refs = filtered
	}

	var client *resty.Client
	if !opts.dryRun {
		if addr == "" {
			return nil, fmt.Errorf("server address is required")
		}
		client, err = newRestoreHTTPClient(enableTLS, insecure, cert)
		if err != nil {
			return nil, err
		}
	}

	restoreLogger := logger.GetLogger("bydbctl", "restore")
	res := &restoreRemoteResult{
		DryRun: opts.dryRun,
		Groups: make([]restoreGroupResult, 0, len(refs)),
	}
	for _, ref := range refs {
		groupRes, groupErr := restoreSingleGroup(ctx, rfs, client, addr, ref, opts.dryRun, restoreLogger)
		if groupErr != nil {
			return nil, groupErr
		}
		res.Groups = append(res.Groups, groupRes)
	}
	return res, nil
}

func restoreSingleGroup(
	ctx context.Context,
	rfs remote.FS,
	client *resty.Client,
	addr string,
	ref mirror.GroupRef,
	dryRun bool,
	l *logger.Logger,
) (restoreGroupResult, error) {
	opID := uuid.NewString()
	start := time.Now()

	snap, err := mirror.LoadGroupSchema(ctx, rfs, ref.CatalogDir, ref.GroupName)
	if err != nil {
		if !dryRun {
			l.Error().
				Str("op_id", opID).
				Str("group", ref.GroupName).
				Int64("revision", 0).
				Dur("duration", time.Since(start)).
				Err(err).
				Msg("failed to load remote group schema snapshot")
		}
		return restoreGroupResult{}, err
	}

	groupName := snap.Group.GetMetadata().GetName()
	summary := restoreGroupResult{
		Group:             groupName,
		Catalog:           snap.CatalogDir,
		Revision:          snap.Revision,
		Resources:         snap.ResourceCount(),
		IndexRules:        sortedResourceNames(snap.IndexRules),
		Measures:          sortedResourceNames(snap.Measures),
		Streams:           sortedResourceNames(snap.Streams),
		Traces:            sortedResourceNames(snap.Traces),
		TopNAggregations:  sortedResourceNames(snap.TopNAggregations),
		IndexRuleBindings: sortedResourceNames(snap.IndexRuleBindings),
	}
	if dryRun {
		return summary, nil
	}

	counts, applyErr := applySnapshotOrdered(ctx, client, addr, snap)
	if applyErr != nil {
		l.Error().
			Str("op_id", opID).
			Str("group", groupName).
			Int64("revision", snap.Revision).
			Dur("duration", time.Since(start)).
			Err(applyErr).
			Msg("failed to restore group schema from remote")
		return restoreGroupResult{}, applyErr
	}
	summary.Created = counts.created
	summary.Updated = counts.updated
	summary.Skipped = counts.skipped

	l.Info().
		Str("op_id", opID).
		Str("group", groupName).
		Int64("revision", snap.Revision).
		Int("resources", snap.ResourceCount()).
		Dur("duration", time.Since(start)).
		Msg("restored group schema from remote")

	return summary, nil
}

type applyCounts struct {
	created int
	updated int
	skipped int
}

func (c *applyCounts) record(act restoreAction) {
	switch act {
	case restoreActionCreated:
		c.created++
	case restoreActionUpdated:
		c.updated++
	case restoreActionSkipped:
		c.skipped++
	}
}

func applySnapshotOrdered(ctx context.Context, client *resty.Client, addr string, snap *mirror.ParsedSnapshot) (applyCounts, error) {
	var counts applyCounts

	// 1. Group
	act, err := applyResource(ctx, client, addr, snap.Group, groupAdapter())
	if err != nil {
		return counts, err
	}
	counts.record(act)

	// 2. IndexRules
	for _, r := range sortedNamedProtos(snap.IndexRules) {
		act, err = applyResource(ctx, client, addr, r, indexRuleAdapter())
		if err != nil {
			return counts, err
		}
		counts.record(act)
	}

	// 3. Catalog resources: Measures, Streams, Traces, TopNAggregations
	for _, r := range sortedNamedProtos(snap.Measures) {
		act, err = applyResource(ctx, client, addr, r, measureAdapter())
		if err != nil {
			return counts, err
		}
		counts.record(act)
	}
	for _, r := range sortedNamedProtos(snap.Streams) {
		act, err = applyResource(ctx, client, addr, r, streamAdapter())
		if err != nil {
			return counts, err
		}
		counts.record(act)
	}
	for _, r := range sortedNamedProtos(snap.Traces) {
		act, err = applyResource(ctx, client, addr, r, traceAdapter())
		if err != nil {
			return counts, err
		}
		counts.record(act)
	}
	for _, r := range sortedNamedProtos(snap.TopNAggregations) {
		act, err = applyResource(ctx, client, addr, r, topNAdapter())
		if err != nil {
			return counts, err
		}
		counts.record(act)
	}

	// 4. IndexRuleBindings
	for _, r := range sortedNamedProtos(snap.IndexRuleBindings) {
		act, err = applyResource(ctx, client, addr, r, indexRuleBindingAdapter())
		if err != nil {
			return counts, err
		}
		counts.record(act)
	}

	return counts, nil
}

type namedMetaProto interface {
	proto.Message
	GetMetadata() *commonv1.Metadata
}

func sortedNamedProtos[T namedMetaProto](items []T) []T {
	if len(items) <= 1 {
		return items
	}
	sorted := append([]T(nil), items...)
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i].GetMetadata().GetName() < sorted[j].GetMetadata().GetName()
	})
	return sorted
}

func sortedResourceNames[T namedMetaProto](items []T) []string {
	if len(items) == 0 {
		return nil
	}
	sorted := sortedNamedProtos(items)
	names := make([]string, 0, len(sorted))
	for _, item := range sorted {
		names = append(names, item.GetMetadata().GetName())
	}
	return names
}

type resourceAdapter[T namedMetaProto] struct {
	kind         string
	createPath   string
	resourcePath func(msg T) string
	prepare      func(msg T) T
	wrapCreate   func(msg T) proto.Message
	wrapUpdate   func(msg T) proto.Message
	unwrapGet    func(body []byte) (T, error)
	equal        func(existing, desired T) bool
	canUpdate    func(existing, desired T) error
}

func applyResource[T namedMetaProto](
	ctx context.Context,
	client *resty.Client,
	addr string,
	rawMsg T,
	adapter resourceAdapter[T],
) (restoreAction, error) {
	desired := adapter.prepare(rawMsg)
	createReqBody, err := restoreProtoMarshaler.Marshal(adapter.wrapCreate(desired))
	if err != nil {
		return "", fmt.Errorf("marshal %s %s: %w", adapter.kind, resourceLabel(desired), err)
	}

	postResp, err := client.R().SetContext(ctx).SetBody(createReqBody).Post(addr + adapter.createPath)
	if err != nil {
		return "", fmt.Errorf("create %s %s: %w", adapter.kind, resourceLabel(desired), err)
	}
	if !isAlreadyExistsResponse(postResp) {
		if respErr := checkHTTPResponse(postResp); respErr != nil {
			return "", fmt.Errorf("create %s %s: %w", adapter.kind, resourceLabel(desired), respErr)
		}
		return restoreActionCreated, nil
	}

	resURL := addr + adapter.resourcePath(desired)
	getResp, err := client.R().SetContext(ctx).Get(resURL)
	if err != nil {
		return "", fmt.Errorf("get existing %s %s: %w", adapter.kind, resourceLabel(desired), err)
	}
	if respErr := checkHTTPResponse(getResp); respErr != nil {
		return "", fmt.Errorf("get existing %s %s: %w", adapter.kind, resourceLabel(desired), respErr)
	}
	existing, err := adapter.unwrapGet(getResp.Body())
	if err != nil {
		return "", fmt.Errorf("decode existing %s %s: %w", adapter.kind, resourceLabel(desired), err)
	}
	if adapter.equal(existing, desired) {
		return restoreActionSkipped, nil
	}
	if adapter.canUpdate != nil {
		if guardErr := adapter.canUpdate(existing, desired); guardErr != nil {
			return "", fmt.Errorf("update %s %s: %w", adapter.kind, resourceLabel(desired), guardErr)
		}
	}

	updateReqBody, err := restoreProtoMarshaler.Marshal(adapter.wrapUpdate(desired))
	if err != nil {
		return "", fmt.Errorf("marshal %s update %s: %w", adapter.kind, resourceLabel(desired), err)
	}
	putResp, err := client.R().SetContext(ctx).SetBody(updateReqBody).Put(resURL)
	if err != nil {
		return "", fmt.Errorf("update %s %s: %w", adapter.kind, resourceLabel(desired), err)
	}
	if respErr := checkHTTPResponse(putResp); respErr != nil {
		return "", fmt.Errorf("update %s %s: %w", adapter.kind, resourceLabel(desired), respErr)
	}
	return restoreActionUpdated, nil
}

func resourceLabel(msg namedMetaProto) string {
	m := msg.GetMetadata()
	if m == nil {
		return ""
	}
	if m.GetGroup() == "" {
		return m.GetName()
	}
	return m.GetGroup() + "." + m.GetName()
}

func isAlreadyExistsResponse(resp *resty.Response) bool {
	if resp == nil {
		return false
	}
	if resp.StatusCode() == http.StatusConflict {
		return true
	}
	var st stpb.Status
	if err := json.Unmarshal(resp.Body(), &st); err == nil && st.Code == int32(codes.AlreadyExists) {
		return true
	}
	return false
}

func checkHTTPResponse(resp *resty.Response) error {
	if resp == nil {
		return errors.New("empty HTTP response")
	}
	var st stpb.Status
	if err := json.Unmarshal(resp.Body(), &st); err == nil && st.Code != int32(codes.OK) {
		return status.FromProto(&st).Err()
	}
	if resp.StatusCode() < http.StatusOK || resp.StatusCode() >= http.StatusMultipleChoices {
		body := strings.TrimSpace(string(resp.Body()))
		if body != "" {
			return fmt.Errorf("unexpected HTTP status code %d: %s", resp.StatusCode(), body)
		}
		return fmt.Errorf("unexpected HTTP status code %d", resp.StatusCode())
	}
	return nil
}

func cloneAndStripGroup(g *commonv1.Group) *commonv1.Group {
	cloned := proto.Clone(g).(*commonv1.Group)
	if cloned.GetMetadata() != nil {
		cloned.Metadata.CreateRevision = 0
		cloned.Metadata.ModRevision = 0
	}
	cloned.UpdatedAt = nil
	for _, st := range cloned.GetResourceOpts().GetStages() {
		if cs := st.GetCloudStorage(); cs != nil {
			cs.VerifyOnSave = false
		}
	}
	return cloned
}

func groupAdapter() resourceAdapter[*commonv1.Group] {
	return resourceAdapter[*commonv1.Group]{
		kind:       "group",
		createPath: "/api/v1/group/schema",
		resourcePath: func(g *commonv1.Group) string {
			return "/api/v1/group/schema/" + url.PathEscape(g.GetMetadata().GetName())
		},
		prepare: cloneAndStripGroup,
		wrapCreate: func(g *commonv1.Group) proto.Message {
			return &databasev1.GroupRegistryServiceCreateRequest{Group: g}
		},
		wrapUpdate: func(g *commonv1.Group) proto.Message {
			return &databasev1.GroupRegistryServiceUpdateRequest{Group: g}
		},
		unwrapGet: func(body []byte) (*commonv1.Group, error) {
			var resp databasev1.GroupRegistryServiceGetResponse
			if err := restoreProtoUnmarshaler.Unmarshal(body, &resp); err != nil {
				return nil, err
			}
			if resp.GetGroup() == nil {
				return nil, errors.New("missing group in GET response")
			}
			return resp.GetGroup(), nil
		},
		equal: func(existing, desired *commonv1.Group) bool {
			e := cloneAndStripGroup(existing)
			d := cloneAndStripGroup(desired)
			if e.GetMetadata() != nil && d.GetMetadata() != nil && d.GetMetadata().GetId() == 0 {
				d.Metadata.Id = e.GetMetadata().GetId()
			}
			return proto.Equal(e, d)
		},
		canUpdate: func(existing, desired *commonv1.Group) error {
			return validate.GroupUpdate(existing, desired)
		},
	}
}

func cloneAndStripSchema[T namedMetaProto](msg T, clearUpdatedAt func(T)) T {
	cloned := proto.Clone(msg).(T)
	if m := cloned.GetMetadata(); m != nil {
		m.CreateRevision = 0
		m.ModRevision = 0
	}
	clearUpdatedAt(cloned)
	return cloned
}

func equalSchema[T namedMetaProto](existing, desired T, clearUpdatedAt func(T)) bool {
	e := cloneAndStripSchema(existing, clearUpdatedAt)
	d := cloneAndStripSchema(desired, clearUpdatedAt)
	if em, dm := e.GetMetadata(), d.GetMetadata(); em != nil && dm != nil && dm.GetId() == 0 {
		dm.Id = em.GetId()
	}
	return proto.Equal(e, d)
}

func namespacedSchemaPath(base string, m *commonv1.Metadata) string {
	return fmt.Sprintf("%s/%s/%s", base, url.PathEscape(m.GetGroup()), url.PathEscape(m.GetName()))
}

func indexRuleAdapter() resourceAdapter[*databasev1.IndexRule] {
	clearTS := func(r *databasev1.IndexRule) { r.UpdatedAt = nil }
	return resourceAdapter[*databasev1.IndexRule]{
		kind:       "index_rule",
		createPath: indexRuleSchemaPath,
		resourcePath: func(r *databasev1.IndexRule) string {
			return namespacedSchemaPath(indexRuleSchemaPath, r.GetMetadata())
		},
		prepare: func(r *databasev1.IndexRule) *databasev1.IndexRule { return cloneAndStripSchema(r, clearTS) },
		wrapCreate: func(r *databasev1.IndexRule) proto.Message {
			return &databasev1.IndexRuleRegistryServiceCreateRequest{IndexRule: r}
		},
		wrapUpdate: func(r *databasev1.IndexRule) proto.Message {
			return &databasev1.IndexRuleRegistryServiceUpdateRequest{IndexRule: r}
		},
		unwrapGet: func(body []byte) (*databasev1.IndexRule, error) {
			var resp databasev1.IndexRuleRegistryServiceGetResponse
			if err := restoreProtoUnmarshaler.Unmarshal(body, &resp); err != nil {
				return nil, err
			}
			if resp.GetIndexRule() == nil {
				return nil, errors.New("missing index_rule in GET response")
			}
			return resp.GetIndexRule(), nil
		},
		equal: func(e, d *databasev1.IndexRule) bool { return equalSchema(e, d, clearTS) },
	}
}

func measureAdapter() resourceAdapter[*databasev1.Measure] {
	clearTS := func(r *databasev1.Measure) { r.UpdatedAt = nil }
	return resourceAdapter[*databasev1.Measure]{
		kind:       "measure",
		createPath: measureSchemaPath,
		resourcePath: func(r *databasev1.Measure) string {
			return namespacedSchemaPath(measureSchemaPath, r.GetMetadata())
		},
		prepare: func(r *databasev1.Measure) *databasev1.Measure { return cloneAndStripSchema(r, clearTS) },
		wrapCreate: func(r *databasev1.Measure) proto.Message {
			return &databasev1.MeasureRegistryServiceCreateRequest{Measure: r}
		},
		wrapUpdate: func(r *databasev1.Measure) proto.Message {
			return &databasev1.MeasureRegistryServiceUpdateRequest{Measure: r}
		},
		unwrapGet: func(body []byte) (*databasev1.Measure, error) {
			var resp databasev1.MeasureRegistryServiceGetResponse
			if err := restoreProtoUnmarshaler.Unmarshal(body, &resp); err != nil {
				return nil, err
			}
			if resp.GetMeasure() == nil {
				return nil, errors.New("missing measure in GET response")
			}
			return resp.GetMeasure(), nil
		},
		equal: func(e, d *databasev1.Measure) bool { return equalSchema(e, d, clearTS) },
	}
}

func streamAdapter() resourceAdapter[*databasev1.Stream] {
	clearTS := func(r *databasev1.Stream) { r.UpdatedAt = nil }
	return resourceAdapter[*databasev1.Stream]{
		kind:       "stream",
		createPath: streamSchemaPath,
		resourcePath: func(r *databasev1.Stream) string {
			return namespacedSchemaPath(streamSchemaPath, r.GetMetadata())
		},
		prepare: func(r *databasev1.Stream) *databasev1.Stream { return cloneAndStripSchema(r, clearTS) },
		wrapCreate: func(r *databasev1.Stream) proto.Message {
			return &databasev1.StreamRegistryServiceCreateRequest{Stream: r}
		},
		wrapUpdate: func(r *databasev1.Stream) proto.Message {
			return &databasev1.StreamRegistryServiceUpdateRequest{Stream: r}
		},
		unwrapGet: func(body []byte) (*databasev1.Stream, error) {
			var resp databasev1.StreamRegistryServiceGetResponse
			if err := restoreProtoUnmarshaler.Unmarshal(body, &resp); err != nil {
				return nil, err
			}
			if resp.GetStream() == nil {
				return nil, errors.New("missing stream in GET response")
			}
			return resp.GetStream(), nil
		},
		equal: func(e, d *databasev1.Stream) bool { return equalSchema(e, d, clearTS) },
	}
}

func traceAdapter() resourceAdapter[*databasev1.Trace] {
	clearTS := func(r *databasev1.Trace) { r.UpdatedAt = nil }
	return resourceAdapter[*databasev1.Trace]{
		kind:       "trace",
		createPath: traceSchemaPath,
		resourcePath: func(r *databasev1.Trace) string {
			return namespacedSchemaPath(traceSchemaPath, r.GetMetadata())
		},
		prepare: func(r *databasev1.Trace) *databasev1.Trace { return cloneAndStripSchema(r, clearTS) },
		wrapCreate: func(r *databasev1.Trace) proto.Message {
			return &databasev1.TraceRegistryServiceCreateRequest{Trace: r}
		},
		wrapUpdate: func(r *databasev1.Trace) proto.Message {
			return &databasev1.TraceRegistryServiceUpdateRequest{Trace: r}
		},
		unwrapGet: func(body []byte) (*databasev1.Trace, error) {
			var resp databasev1.TraceRegistryServiceGetResponse
			if err := restoreProtoUnmarshaler.Unmarshal(body, &resp); err != nil {
				return nil, err
			}
			if resp.GetTrace() == nil {
				return nil, errors.New("missing trace in GET response")
			}
			return resp.GetTrace(), nil
		},
		equal: func(e, d *databasev1.Trace) bool { return equalSchema(e, d, clearTS) },
	}
}

func topNAdapter() resourceAdapter[*databasev1.TopNAggregation] {
	clearTS := func(r *databasev1.TopNAggregation) { r.UpdatedAt = nil }
	return resourceAdapter[*databasev1.TopNAggregation]{
		kind:       "top_n_aggregation",
		createPath: topnSchemaPath,
		resourcePath: func(r *databasev1.TopNAggregation) string {
			return namespacedSchemaPath(topnSchemaPath, r.GetMetadata())
		},
		prepare: func(r *databasev1.TopNAggregation) *databasev1.TopNAggregation {
			return cloneAndStripSchema(r, clearTS)
		},
		wrapCreate: func(r *databasev1.TopNAggregation) proto.Message {
			return &databasev1.TopNAggregationRegistryServiceCreateRequest{TopNAggregation: r}
		},
		wrapUpdate: func(r *databasev1.TopNAggregation) proto.Message {
			return &databasev1.TopNAggregationRegistryServiceUpdateRequest{TopNAggregation: r}
		},
		unwrapGet: func(body []byte) (*databasev1.TopNAggregation, error) {
			var resp databasev1.TopNAggregationRegistryServiceGetResponse
			if err := restoreProtoUnmarshaler.Unmarshal(body, &resp); err != nil {
				return nil, err
			}
			if resp.GetTopNAggregation() == nil {
				return nil, errors.New("missing top_n_aggregation in GET response")
			}
			return resp.GetTopNAggregation(), nil
		},
		equal: func(e, d *databasev1.TopNAggregation) bool { return equalSchema(e, d, clearTS) },
	}
}

func indexRuleBindingAdapter() resourceAdapter[*databasev1.IndexRuleBinding] {
	clearTS := func(r *databasev1.IndexRuleBinding) { r.UpdatedAt = nil }
	return resourceAdapter[*databasev1.IndexRuleBinding]{
		kind:       "index_rule_binding",
		createPath: indexRuleBindingSchemaPath,
		resourcePath: func(r *databasev1.IndexRuleBinding) string {
			return namespacedSchemaPath(indexRuleBindingSchemaPath, r.GetMetadata())
		},
		prepare: func(r *databasev1.IndexRuleBinding) *databasev1.IndexRuleBinding {
			return cloneAndStripSchema(r, clearTS)
		},
		wrapCreate: func(r *databasev1.IndexRuleBinding) proto.Message {
			return &databasev1.IndexRuleBindingRegistryServiceCreateRequest{IndexRuleBinding: r}
		},
		wrapUpdate: func(r *databasev1.IndexRuleBinding) proto.Message {
			return &databasev1.IndexRuleBindingRegistryServiceUpdateRequest{IndexRuleBinding: r}
		},
		unwrapGet: func(body []byte) (*databasev1.IndexRuleBinding, error) {
			var resp databasev1.IndexRuleBindingRegistryServiceGetResponse
			if err := restoreProtoUnmarshaler.Unmarshal(body, &resp); err != nil {
				return nil, err
			}
			if resp.GetIndexRuleBinding() == nil {
				return nil, errors.New("missing index_rule_binding in GET response")
			}
			return resp.GetIndexRuleBinding(), nil
		},
		equal: func(e, d *databasev1.IndexRuleBinding) bool { return equalSchema(e, d, clearTS) },
	}
}
