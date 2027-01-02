package fwprovider

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/apache/airflow-client-go/airflow"
	"github.com/drfaust92/terraform-provider-airflow/internal/client"
	"github.com/hashicorp/terraform-plugin-framework-timeouts/resource/timeouts"
	"github.com/hashicorp/terraform-plugin-framework/diag"
	"github.com/hashicorp/terraform-plugin-framework/path"
	"github.com/hashicorp/terraform-plugin-framework/resource"
	"github.com/hashicorp/terraform-plugin-framework/resource/identityschema"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/mapplanmodifier"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/planmodifier"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/stringplanmodifier"
	"github.com/hashicorp/terraform-plugin-framework/types"
)

var (
	_ resource.Resource                = &dagRunResource{}
	_ resource.ResourceWithConfigure   = &dagRunResource{}
	_ resource.ResourceWithImportState = &dagRunResource{}
	_ resource.ResourceWithIdentity    = &dagRunResource{}
)

func newDagRunResource() resource.Resource {
	return &dagRunResource{}
}

type dagRunResource struct {
	config client.ProviderConfig
}

type dagRunResourceModel struct {
	ID       types.String `tfsdk:"id"`
	DagID    types.String `tfsdk:"dag_id"`
	DagRunID types.String `tfsdk:"dag_run_id"`
	Conf     types.Map    `tfsdk:"conf"`
	State    types.String `tfsdk:"state"`

	BundleVersion types.String `tfsdk:"bundle_version"`
	DrainDag      types.Bool   `tfsdk:"drain_dag"`
	PartitionKey  types.String `tfsdk:"partition_key"`

	Timeouts timeouts.Value `tfsdk:"timeouts"`
}

func (r *dagRunResource) Metadata(_ context.Context, req resource.MetadataRequest, resp *resource.MetadataResponse) {
	resp.TypeName = req.ProviderTypeName + "_dag_run"
}

func (r *dagRunResource) Schema(ctx context.Context, _ resource.SchemaRequest, resp *resource.SchemaResponse) {
	resp.Schema = schema.Schema{
		MarkdownDescription: "Provides an Airflow dag run resource (triggers a DAG).",
		Attributes: map[string]schema.Attribute{
			"id": schema.StringAttribute{
				MarkdownDescription: "The DAG run identifier in the form `dag_id:dag_run_id`.",
				Computed:            true,
				PlanModifiers: []planmodifier.String{
					stringplanmodifier.UseStateForUnknown(),
				},
			},
			"dag_id": schema.StringAttribute{
				MarkdownDescription: "The DAG ID to run.",
				Required:            true,
				PlanModifiers: []planmodifier.String{
					stringplanmodifier.RequiresReplace(),
				},
			},
			"dag_run_id": schema.StringAttribute{
				MarkdownDescription: "The DAG Run ID. If a value is not passed, a random one will be generated based on execution date.",
				Optional:            true,
				Computed:            true,
				PlanModifiers: []planmodifier.String{
					stringplanmodifier.RequiresReplace(),
					stringplanmodifier.UseStateForUnknown(),
				},
			},
			"conf": schema.MapAttribute{
				MarkdownDescription: "A map describing additional configuration parameters.",
				Optional:            true,
				Computed:            true,
				ElementType:         types.StringType,
				PlanModifiers: []planmodifier.Map{
					mapplanmodifier.RequiresReplace(),
					mapplanmodifier.UseStateForUnknown(),
				},
			},
			"bundle_version": schema.StringAttribute{
				MarkdownDescription: "The version of the DAG bundle to run. Defaults to the version Airflow picks. Setting it requires Airflow 3.4 or later.",
				Optional:            true,
				Computed:            true,
				PlanModifiers: []planmodifier.String{
					stringplanmodifier.RequiresReplaceIfConfigured(),
					stringplanmodifier.UseStateForUnknown(),
				},
			},
			"drain_dag": schema.BoolAttribute{
				MarkdownDescription: "Drain the DAG together with this run: Airflow creates no new scheduled runs and pauses the DAG once its unfinished runs are done. On a paused DAG, this lets its unfinished runs start. Only used when the run is created. Don't combine it with an `airflow_dag` that sets `is_paused = false` for the same DAG. Requires Airflow 3.4 or later.",
				Optional:            true,
			},
			"partition_key": schema.StringAttribute{
				MarkdownDescription: "The partition key of the run, for partitioned DAGs, in the format its timetable uses (for example `2027-01-01T00:00:00`). Setting it requires Airflow 3.2 or later.",
				Optional:            true,
				Computed:            true,
				PlanModifiers: []planmodifier.String{
					stringplanmodifier.RequiresReplaceIfConfigured(),
					stringplanmodifier.UseStateForUnknown(),
				},
			},
			"state": schema.StringAttribute{
				MarkdownDescription: "The DAG state.",
				Computed:            true,
			},
		},
		Blocks: map[string]schema.Block{
			"timeouts": timeouts.Block(ctx, timeouts.Opts{Create: true}),
		},
	}
}

func (r *dagRunResource) Configure(_ context.Context, req resource.ConfigureRequest, resp *resource.ConfigureResponse) {
	cfg, ok := providerConfig(req.ProviderData, &resp.Diagnostics)
	if !ok {
		return
	}

	r.config = cfg
}

func (r *dagRunResource) Create(ctx context.Context, req resource.CreateRequest, resp *resource.CreateResponse) {
	var plan dagRunResourceModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	if resp.Diagnostics.HasError() {
		return
	}

	createTimeout, diags := plan.Timeouts.Create(ctx, 10*time.Minute)
	resp.Diagnostics.Append(diags...)
	if resp.Diagnostics.HasError() {
		return
	}

	dagID := plan.DagID.ValueString()
	dagRun := *airflow.NewDAGRunWithDefaults()
	if !plan.DagRunID.IsNull() && !plan.DagRunID.IsUnknown() {
		dagRun.SetDagRunId(plan.DagRunID.ValueString())
	}
	if conf := r.expandConf(ctx, plan.Conf, &resp.Diagnostics); conf != nil {
		dagRun.SetConf(conf)
	}
	if resp.Diagnostics.HasError() {
		return
	}

	if isAPIV2(r.config.ApiClient) {
		// Airflow 3 rejects a request without it; null is a run without one.
		dagRun.SetLogicalDateNil()
	}

	body := dagRunRequest{dagRun: dagRun, extra: map[string]any{}}
	if !plan.BundleVersion.IsNull() && !plan.BundleVersion.IsUnknown() {
		body.extra["bundle_version"] = plan.BundleVersion.ValueString()
	}
	if !plan.PartitionKey.IsNull() && !plan.PartitionKey.IsUnknown() {
		body.extra["partition_key"] = plan.PartitionKey.ValueString()
	}
	if plan.DrainDag.ValueBool() {
		body.extra["drain_dag"] = true
	}

	var res struct {
		DagRunID string `json:"dag_run_id"`
	}
	httpResp, err := sendJSON(r.config.AuthContext, r.config.ApiClient, http.MethodPost, "/dags/"+url.PathEscape(dagID)+"/dagRuns", body, &res)
	if err != nil {
		resp.Diagnostics.AddError("Failed to create Airflow DAG run", clientError("create", dagID, httpResp, err))
		return
	}

	id := fmt.Sprintf("%s:%s", dagID, res.DagRunID)
	plan.ID = types.StringValue(id)

	if !r.waitForRun(ctx, id, createTimeout, &resp.Diagnostics) {
		return
	}

	if found := r.readInto(ctx, &plan, &resp.Diagnostics); resp.Diagnostics.HasError() {
		return
	} else if !found {
		resp.Diagnostics.AddError("Failed to read Airflow DAG run after create", fmt.Sprintf("DAG run %q not found immediately after creation", id))
		return
	}

	resp.Diagnostics.Append(resp.State.Set(ctx, &plan)...)
	resp.Diagnostics.Append(resp.Identity.Set(ctx, dagRunIdentity(plan.ID))...)
}

func (r *dagRunResource) Read(ctx context.Context, req resource.ReadRequest, resp *resource.ReadResponse) {
	var state dagRunResourceModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}

	found := r.readInto(ctx, &state, &resp.Diagnostics)
	if resp.Diagnostics.HasError() {
		return
	}
	if !found {
		// Terraform before 1.12 sends no prior identity, and the framework
		// rejects a read without one even when the resource is gone.
		resp.Diagnostics.Append(resp.Identity.Set(ctx, dagRunIdentity(state.ID))...)
		resp.State.RemoveResource(ctx)
		return
	}

	resp.Diagnostics.Append(resp.State.Set(ctx, &state)...)
	resp.Diagnostics.Append(resp.Identity.Set(ctx, dagRunIdentity(state.ID))...)
}

// Update only records drain_dag and timeouts, which matter when the run is
// created; every other configurable attribute forces a replace. It reads the run
// because computed attributes missing from an older state are unknown here.
func (r *dagRunResource) Update(ctx context.Context, req resource.UpdateRequest, resp *resource.UpdateResponse) {
	var plan dagRunResourceModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	if resp.Diagnostics.HasError() {
		return
	}
	if found := r.readInto(ctx, &plan, &resp.Diagnostics); resp.Diagnostics.HasError() {
		return
	} else if !found {
		resp.Diagnostics.AddError("Failed to read Airflow DAG run", fmt.Sprintf("DAG run %q not found", plan.ID.ValueString()))
		return
	}
	resp.Diagnostics.Append(resp.State.Set(ctx, &plan)...)
	resp.Diagnostics.Append(resp.Identity.Set(ctx, dagRunIdentity(plan.ID))...)
}

func (r *dagRunResource) Delete(ctx context.Context, req resource.DeleteRequest, resp *resource.DeleteResponse) {
	var state dagRunResourceModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}

	dagID, dagRunID, err := parseDagRunID(state.ID.ValueString())
	if err != nil {
		resp.Diagnostics.AddError("Invalid DAG run ID", err.Error())
		return
	}

	httpResp, err := r.config.ApiClient.DAGRunApi.DeleteDagRun(r.config.AuthContext, dagID, dagRunID).Execute()
	if err != nil {
		if httpResp != nil && httpResp.StatusCode == http.StatusNotFound {
			return
		}
		resp.Diagnostics.AddError("Failed to delete Airflow DAG run", clientError("delete", state.ID.ValueString(), httpResp, err))
	}
}

// dagRunIdentityModel is the resource identity for airflow_dag_run.
type dagRunIdentityModel struct {
	DagID    types.String `tfsdk:"dag_id"`
	DagRunID types.String `tfsdk:"dag_run_id"`
}

func (r *dagRunResource) IdentitySchema(_ context.Context, _ resource.IdentitySchemaRequest, resp *resource.IdentitySchemaResponse) {
	resp.IdentitySchema = identityschema.Schema{
		Attributes: map[string]identityschema.Attribute{
			"dag_id": identityschema.StringAttribute{
				RequiredForImport: true,
				Description:       "The DAG ID.",
			},
			"dag_run_id": identityschema.StringAttribute{
				RequiredForImport: true,
				Description:       "The DAG run ID.",
			},
		},
	}
}

// dagRunIdentity builds the resource identity from the DAG-ID:DAG-RUN-ID resource ID.
func dagRunIdentity(id types.String) dagRunIdentityModel {
	dagID, dagRunID, _ := parseDagRunID(id.ValueString())
	return dagRunIdentityModel{DagID: types.StringValue(dagID), DagRunID: types.StringValue(dagRunID)}
}

func (r *dagRunResource) ImportState(ctx context.Context, req resource.ImportStateRequest, resp *resource.ImportStateResponse) {
	if req.ID != "" {
		resource.ImportStatePassthroughID(ctx, path.Root("id"), req, resp)
		return
	}

	var identity dagRunIdentityModel
	resp.Diagnostics.Append(req.Identity.Get(ctx, &identity)...)
	if resp.Diagnostics.HasError() {
		return
	}
	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("id"), fmt.Sprintf("%s:%s", identity.DagID.ValueString(), identity.DagRunID.ValueString()))...)
}

// readInto fetches the DAG run identified by m.ID and populates m. Returns false
// (without diagnostics) when the DAG run no longer exists.
func (r *dagRunResource) readInto(ctx context.Context, m *dagRunResourceModel, diags *diag.Diagnostics) (found bool) {
	dagID, dagRunID, err := parseDagRunID(m.ID.ValueString())
	if err != nil {
		diags.AddError("Invalid DAG run ID", err.Error())
		return false
	}

	dagRun, httpResp, err := r.config.ApiClient.DAGRunApi.GetDagRun(r.config.AuthContext, dagID, dagRunID).Execute()
	if httpResp != nil && httpResp.StatusCode == http.StatusNotFound {
		return false
	}
	if err != nil {
		diags.AddError("Failed to read Airflow DAG run", clientError("read", m.ID.ValueString(), httpResp, err))
		return false
	}

	m.DagID = types.StringValue(dagRun.GetDagId())
	m.DagRunID = types.StringValue(dagRun.GetDagRunId())
	m.State = types.StringValue(string(dagRun.GetState()))

	// Null on Airflow versions that don't report them.
	var extra struct {
		BundleVersion *string `json:"bundle_version"`
		PartitionKey  *string `json:"partition_key"`
	}
	if err := decodeExtra(httpResp, &extra); err != nil {
		diags.AddError("Failed to read Airflow DAG run", clientError("read", m.ID.ValueString(), httpResp, err))
		return false
	}
	m.BundleVersion = types.StringPointerValue(extra.BundleVersion)
	m.PartitionKey = types.StringPointerValue(extra.PartitionKey)

	conf := dagRun.GetConf()
	confMap := make(map[string]string, len(conf))
	for k, v := range conf {
		confMap[k] = fmt.Sprintf("%v", v)
	}
	confValue, d := types.MapValueFrom(ctx, types.StringType, confMap)
	diags.Append(d...)
	m.Conf = confValue

	return true
}

// waitForRun polls until the DAG run reaches the "success" state, mirroring the
// SDKv2 StateChangeConf (pending: queued/running/success, target: success).
func (r *dagRunResource) waitForRun(ctx context.Context, id string, timeout time.Duration, diags *diag.Diagnostics) bool {
	dagID, dagRunID, err := parseDagRunID(id)
	if err != nil {
		diags.AddError("Invalid DAG run ID", err.Error())
		return false
	}

	deadline := time.Now().Add(timeout)
	for {
		dagRun, httpResp, err := r.config.ApiClient.DAGRunApi.GetDagRun(r.config.AuthContext, dagID, dagRunID).Execute()
		if err != nil {
			diags.AddError("Failed to poll Airflow DAG run", clientError("get DAG run", id, httpResp, err))
			return false
		}

		switch state := string(dagRun.GetState()); state {
		case "success":
			return true
		case "queued", "running":
			// keep waiting
		default:
			diags.AddError("Unexpected DAG run state", fmt.Sprintf("DAG run %q entered unexpected state %q while waiting for success", id, state))
			return false
		}

		if time.Now().After(deadline) {
			diags.AddError("Timed out waiting for DAG run", fmt.Sprintf("DAG run %q did not finish within %s", id, timeout))
			return false
		}

		select {
		case <-ctx.Done():
			diags.AddError("Cancelled waiting for DAG run", ctx.Err().Error())
			return false
		case <-time.After(5 * time.Second):
		}
	}
}

func (r *dagRunResource) expandConf(ctx context.Context, m types.Map, diags *diag.Diagnostics) map[string]interface{} {
	if m.IsNull() || m.IsUnknown() {
		return nil
	}

	elements := make(map[string]string, len(m.Elements()))
	diags.Append(m.ElementsAs(ctx, &elements, false)...)
	if diags.HasError() {
		return nil
	}

	conf := make(map[string]interface{}, len(elements))
	for k, v := range elements {
		conf[k] = v
	}
	return conf
}

// dagRunRequest is a DAG run with fields the generated client doesn't know.
type dagRunRequest struct {
	dagRun airflow.DAGRun
	extra  map[string]any
}

func (r dagRunRequest) MarshalJSON() ([]byte, error) {
	data, err := json.Marshal(r.dagRun)
	if err != nil {
		return nil, err
	}
	fields := map[string]any{}
	if err := json.Unmarshal(data, &fields); err != nil {
		return nil, err
	}
	for k, v := range r.extra {
		fields[k] = v
	}
	return json.Marshal(fields)
}

func parseDagRunID(id string) (string, string, error) {
	parts := strings.SplitN(id, ":", 2)
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return "", "", fmt.Errorf("unexpected format of ID (%s), expected DAG-ID:DAG-RUN-ID", id)
	}
	return parts[0], parts[1], nil
}
