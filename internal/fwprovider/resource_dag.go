package fwprovider

import (
	"context"
	"fmt"
	"net/http"
	"net/url"

	"github.com/apache/airflow-client-go/airflow"
	"github.com/drfaust92/terraform-provider-airflow/internal/client"
	"github.com/hashicorp/terraform-plugin-framework/diag"
	"github.com/hashicorp/terraform-plugin-framework/path"
	"github.com/hashicorp/terraform-plugin-framework/resource"
	"github.com/hashicorp/terraform-plugin-framework/resource/identityschema"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/booldefault"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/planmodifier"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/stringplanmodifier"
	"github.com/hashicorp/terraform-plugin-framework/types"
)

var (
	_ resource.Resource                = &dagResource{}
	_ resource.ResourceWithConfigure   = &dagResource{}
	_ resource.ResourceWithImportState = &dagResource{}
	_ resource.ResourceWithIdentity    = &dagResource{}
)

func newDagResource() resource.Resource {
	return &dagResource{}
}

type dagResource struct {
	config client.ProviderConfig
}

type dagResourceModel struct {
	ID          types.String `tfsdk:"id"`
	DagID       types.String `tfsdk:"dag_id"`
	Description types.String `tfsdk:"description"`
	DeleteDag   types.Bool   `tfsdk:"delete_dag"`
	Drain       types.Bool   `tfsdk:"drain"`
	FileToken   types.String `tfsdk:"file_token"`
	Fileloc     types.String `tfsdk:"fileloc"`
	IsActive    types.Bool   `tfsdk:"is_active"`
	IsPaused    types.Bool   `tfsdk:"is_paused"`
	IsSubdag    types.Bool   `tfsdk:"is_subdag"`
	RootDagID   types.String `tfsdk:"root_dag_id"`
}

func (r *dagResource) Metadata(_ context.Context, req resource.MetadataRequest, resp *resource.MetadataResponse) {
	resp.TypeName = req.ProviderTypeName + "_dag"
}

func (r *dagResource) Schema(_ context.Context, _ resource.SchemaRequest, resp *resource.SchemaResponse) {
	resp.Schema = schema.Schema{
		MarkdownDescription: "Provides an Airflow DAG. This resource adopts an existing DAG and does not create one; on delete, the DAG is only removed from state and not actually deleted (unless `delete_dag` is set).",
		Attributes: map[string]schema.Attribute{
			"id": schema.StringAttribute{
				MarkdownDescription: "The DAG ID.",
				Computed:            true,
				PlanModifiers: []planmodifier.String{
					stringplanmodifier.UseStateForUnknown(),
				},
			},
			"dag_id": schema.StringAttribute{
				MarkdownDescription: "The ID of the DAG.",
				Required:            true,
				PlanModifiers: []planmodifier.String{
					stringplanmodifier.RequiresReplace(),
				},
			},
			"description": schema.StringAttribute{
				MarkdownDescription: "User-provided DAG description, which can consist of several sentences or paragraphs that describe DAG contents.",
				Computed:            true,
			},
			"delete_dag": schema.BoolAttribute{
				MarkdownDescription: "Whether to delete the DAG when deleted from Terraform.",
				Optional:            true,
				Computed:            true,
				Default:             booldefault.StaticBool(false),
			},
			// No default: one would show a change on every existing resource.
			"drain": schema.BoolAttribute{
				MarkdownDescription: "With `is_paused = true`, let the DAG's unfinished runs finish before it pauses, instead of pausing it right away. Airflow creates no new scheduled runs meanwhile, and `is_paused` reads as `true`. Has no effect with `is_paused = false`. Requires Airflow 3.4 or later.",
				Optional:            true,
			},
			"file_token": schema.StringAttribute{
				MarkdownDescription: "The key containing the encrypted path to the file. Encryption and decryption take place only on the server. This prevents the client from reading a non-DAG file.",
				Computed:            true,
			},
			"fileloc": schema.StringAttribute{
				MarkdownDescription: "The absolute path to the file.",
				Computed:            true,
			},
			"is_active": schema.BoolAttribute{
				MarkdownDescription: "Whether the DAG is currently seen by the scheduler(s).",
				Computed:            true,
			},
			"is_paused": schema.BoolAttribute{
				MarkdownDescription: "Whether the DAG is paused.",
				Required:            true,
			},
			"is_subdag": schema.BoolAttribute{
				MarkdownDescription: "Whether the DAG is a SubDAG.",
				Computed:            true,
			},
			"root_dag_id": schema.StringAttribute{
				MarkdownDescription: "If the DAG is a SubDAG then it is the top level DAG identifier. Otherwise, null.",
				Computed:            true,
			},
		},
	}
}

func (r *dagResource) Configure(_ context.Context, req resource.ConfigureRequest, resp *resource.ConfigureResponse) {
	cfg, ok := providerConfig(req.ProviderData, &resp.Diagnostics)
	if !ok {
		return
	}

	r.config = cfg
}

// airflow_dag adopts an existing DAG, so Create and Update both patch it.
func (r *dagResource) Create(ctx context.Context, req resource.CreateRequest, resp *resource.CreateResponse) {
	var plan dagResourceModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	if resp.Diagnostics.HasError() {
		return
	}

	plan.ID = types.StringValue(plan.DagID.ValueString())
	r.apply(&plan, true, &resp.Diagnostics)
	if resp.Diagnostics.HasError() {
		return
	}

	resp.Diagnostics.Append(resp.State.Set(ctx, &plan)...)
	resp.Diagnostics.Append(resp.Identity.Set(ctx, dagIdentity(plan.ID))...)
}

func (r *dagResource) Read(ctx context.Context, req resource.ReadRequest, resp *resource.ReadResponse) {
	var state dagResourceModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}

	found := r.readInto(&state, &resp.Diagnostics)
	if resp.Diagnostics.HasError() {
		return
	}
	if !found {
		// Terraform before 1.12 sends no prior identity, and the framework
		// rejects a read without one even when the resource is gone.
		resp.Diagnostics.Append(resp.Identity.Set(ctx, dagIdentity(state.ID))...)
		resp.State.RemoveResource(ctx)
		return
	}

	resp.Diagnostics.Append(resp.State.Set(ctx, &state)...)
	resp.Diagnostics.Append(resp.Identity.Set(ctx, dagIdentity(state.ID))...)
}

func (r *dagResource) Update(ctx context.Context, req resource.UpdateRequest, resp *resource.UpdateResponse) {
	var plan, state dagResourceModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}

	r.apply(&plan, !plan.IsPaused.Equal(state.IsPaused), &resp.Diagnostics)
	if resp.Diagnostics.HasError() {
		return
	}

	resp.Diagnostics.Append(resp.State.Set(ctx, &plan)...)
	resp.Diagnostics.Append(resp.Identity.Set(ctx, dagIdentity(plan.ID))...)
}

func (r *dagResource) Delete(ctx context.Context, req resource.DeleteRequest, resp *resource.DeleteResponse) {
	var state dagResourceModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}

	// Only actually delete the DAG when delete_dag is set; otherwise it is just
	// removed from state.
	if !state.DeleteDag.ValueBool() {
		return
	}

	id := state.ID.ValueString()
	httpResp, err := r.config.ApiClient.DAGApi.DeleteDag(r.config.AuthContext, id).Execute()
	if err != nil {
		if httpResp != nil && httpResp.StatusCode == http.StatusNotFound {
			return
		}
		resp.Diagnostics.AddError("Failed to delete Airflow DAG", clientError("delete", id, httpResp, err))
	}
}

// dagIdentityModel is the resource identity for airflow_dag.
type dagIdentityModel struct {
	DagID types.String `tfsdk:"dag_id"`
}

func (r *dagResource) IdentitySchema(_ context.Context, _ resource.IdentitySchemaRequest, resp *resource.IdentitySchemaResponse) {
	resp.IdentitySchema = identityschema.Schema{
		Attributes: map[string]identityschema.Attribute{
			"dag_id": identityschema.StringAttribute{
				RequiredForImport: true,
				Description:       "The DAG ID.",
			},
		},
	}
}

// dagIdentity builds the resource identity from the resource ID.
func dagIdentity(id types.String) dagIdentityModel {
	return dagIdentityModel{DagID: id}
}

func (r *dagResource) ImportState(ctx context.Context, req resource.ImportStateRequest, resp *resource.ImportStateResponse) {
	resource.ImportStatePassthroughWithIdentity(ctx, path.Root("id"), path.Root("dag_id"), req, resp)
}

const (
	dagActive   = "active"
	dagDraining = "draining"
)

// apply pauses, drains or unpauses the DAG and refreshes the model. Setting
// is_paused ends a drain, so one started outside Terraform is left alone unless
// is_paused itself changes.
func (r *dagResource) apply(m *dagResourceModel, pauseChanged bool, diags *diag.Diagnostics) {
	dagID := m.DagID.ValueString()
	drain := m.IsPaused.ValueBool() && m.Drain.ValueBool()

	setPaused := !drain
	if drain || (!m.IsPaused.ValueBool() && !pauseChanged) {
		_, state, httpResp, err := r.getDag(dagID)
		if err != nil {
			diags.AddError("Failed to read Airflow DAG", clientError("read", dagID, httpResp, err))
			return
		}
		switch {
		case drain && state == "":
			diags.AddAttributeError(path.Root("drain"), "Draining is not supported", "drain requires Airflow 3.4 or later.")
			return
		case drain && state == dagActive:
			body := map[string]string{"scheduling_state": dagDraining}
			httpResp, err := sendJSON(r.config.AuthContext, r.config.ApiClient, http.MethodPatch, "/dags/"+url.PathEscape(dagID)+"?update_mask=scheduling_state", body, &struct{}{})
			if err != nil {
				diags.AddError("Failed to drain Airflow DAG", clientError("drain", dagID, httpResp, err))
				return
			}
		case state == dagDraining:
			setPaused = false
		}
	}

	if setPaused {
		dag := *airflow.NewDAG()
		dag.SetIsPaused(m.IsPaused.ValueBool())

		_, httpResp, err := r.config.ApiClient.DAGApi.PatchDag(r.config.AuthContext, dagID).DAG(dag).Execute()
		if err != nil {
			diags.AddError("Failed to update Airflow DAG", clientError("update", dagID, httpResp, err))
			return
		}
	}

	if found := r.readInto(m, diags); diags.HasError() {
		return
	} else if !found {
		diags.AddError("Failed to read Airflow DAG after update", fmt.Sprintf("DAG %q not found", dagID))
	}
}

// getDag fetches the DAG and its scheduling state, which is empty before
// Airflow 3.4.
func (r *dagResource) getDag(id string) (*airflow.DAG, string, *http.Response, error) {
	dag, httpResp, err := r.config.ApiClient.DAGApi.GetDag(r.config.AuthContext, id).Execute()
	if err != nil {
		return nil, "", httpResp, err
	}
	var extra struct {
		SchedulingState string `json:"scheduling_state"`
	}
	err = decodeExtra(httpResp, &extra)
	return dag, extra.SchedulingState, httpResp, err
}

// readInto fetches the DAG identified by m.ID and populates m (except delete_dag
// and drain, which are Terraform-only). Returns false (without diagnostics) when the DAG no
// longer exists.
func (r *dagResource) readInto(m *dagResourceModel, diags *diag.Diagnostics) (found bool) {
	id := m.ID.ValueString()

	dag, state, httpResp, err := r.getDag(id)
	if httpResp != nil && httpResp.StatusCode == http.StatusNotFound {
		return false
	}
	if err != nil {
		diags.AddError("Failed to read Airflow DAG", clientError("read", id, httpResp, err))
		return false
	}

	m.DagID = types.StringValue(dag.GetDagId())
	// A requested drain ends in a paused DAG, so it isn't drift.
	draining := m.Drain.ValueBool() && state == dagDraining
	m.IsPaused = types.BoolValue(draining || derefBool(dag.IsPaused.Get()))
	m.IsActive = types.BoolValue(derefBool(dag.IsActive.Get()))
	m.IsSubdag = types.BoolValue(dag.GetIsSubdag())
	m.Description = types.StringValue(derefString(dag.Description.Get()))
	m.FileToken = types.StringValue(dag.GetFileToken())
	m.Fileloc = types.StringValue(dag.GetFileloc())
	m.RootDagID = types.StringValue(derefString(dag.RootDagId.Get()))
	return true
}

func derefBool(p *bool) bool {
	if p != nil {
		return *p
	}
	return false
}

func derefString(p *string) string {
	if p != nil {
		return *p
	}
	return ""
}
