package fwprovider

import (
	"context"
	"fmt"
	"net/http"

	"github.com/apache/airflow-client-go/airflow"
	"github.com/drfaust92/terraform-provider-airflow/internal/client"
	"github.com/hashicorp/terraform-plugin-framework-validators/resourcevalidator"
	"github.com/hashicorp/terraform-plugin-framework-validators/setvalidator"
	"github.com/hashicorp/terraform-plugin-framework-validators/stringvalidator"
	"github.com/hashicorp/terraform-plugin-framework/diag"
	"github.com/hashicorp/terraform-plugin-framework/path"
	"github.com/hashicorp/terraform-plugin-framework/resource"
	"github.com/hashicorp/terraform-plugin-framework/resource/identityschema"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/planmodifier"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/stringplanmodifier"
	"github.com/hashicorp/terraform-plugin-framework/schema/validator"
	"github.com/hashicorp/terraform-plugin-framework/tfsdk"
	"github.com/hashicorp/terraform-plugin-framework/types"
)

var (
	_ resource.Resource                     = &userResource{}
	_ resource.ResourceWithConfigure        = &userResource{}
	_ resource.ResourceWithImportState      = &userResource{}
	_ resource.ResourceWithIdentity         = &userResource{}
	_ resource.ResourceWithConfigValidators = &userResource{}
)

func newUserResource() resource.Resource {
	return &userResource{}
}

type userResource struct {
	config client.ProviderConfig
}

type userResourceModel struct {
	ID                types.String `tfsdk:"id"`
	Active            types.Bool   `tfsdk:"active"`
	Email             types.String `tfsdk:"email"`
	FailedLoginCount  types.Int64  `tfsdk:"failed_login_count"`
	FirstName         types.String `tfsdk:"first_name"`
	LastName          types.String `tfsdk:"last_name"`
	LoginCount        types.String `tfsdk:"login_count"`
	Roles             []string     `tfsdk:"roles"`
	Username          types.String `tfsdk:"username"`
	Password          types.String `tfsdk:"password"`
	PasswordWO        types.String `tfsdk:"password_wo"`
	PasswordWOVersion types.String `tfsdk:"password_wo_version"`
}

func (r *userResource) Metadata(_ context.Context, req resource.MetadataRequest, resp *resource.MetadataResponse) {
	resp.TypeName = req.ProviderTypeName + "_user"
}

func (r *userResource) Schema(_ context.Context, _ resource.SchemaRequest, resp *resource.SchemaResponse) {
	resp.Schema = schema.Schema{
		MarkdownDescription: "Provides an Airflow user. On Airflow 3, set the provider `auth_manager_base_path` (e.g. `/auth/fab/v1`). It does not work with the provider `mwaa_environment_name` on Airflow 3: MWAA `InvokeRestApi` does not reach the auth manager API.",
		Attributes: map[string]schema.Attribute{
			"id": schema.StringAttribute{
				MarkdownDescription: "The username.",
				Computed:            true,
				PlanModifiers: []planmodifier.String{
					stringplanmodifier.UseStateForUnknown(),
				},
			},
			"active": schema.BoolAttribute{
				MarkdownDescription: "Whether the user is active.",
				Computed:            true,
			},
			"email": schema.StringAttribute{
				MarkdownDescription: "The user's email.",
				Required:            true,
				PlanModifiers: []planmodifier.String{
					stringplanmodifier.RequiresReplace(),
				},
			},
			"failed_login_count": schema.Int64Attribute{
				MarkdownDescription: "The number of times the login failed.",
				Computed:            true,
			},
			"first_name": schema.StringAttribute{
				MarkdownDescription: "The user firstname.",
				Required:            true,
			},
			"last_name": schema.StringAttribute{
				MarkdownDescription: "The user lastname.",
				Required:            true,
			},
			"login_count": schema.StringAttribute{
				MarkdownDescription: "The login count.",
				Computed:            true,
			},
			"roles": schema.SetAttribute{
				MarkdownDescription: "A set of User roles to attach to the User.",
				Required:            true,
				ElementType:         types.StringType,
				Validators: []validator.Set{
					setvalidator.SizeAtLeast(1),
				},
			},
			"username": schema.StringAttribute{
				MarkdownDescription: "The username.",
				Required:            true,
				PlanModifiers: []planmodifier.String{
					stringplanmodifier.RequiresReplace(),
				},
			},
			"password": schema.StringAttribute{
				MarkdownDescription: "The user password. Exactly one of `password` or `password_wo` must be set.",
				Optional:            true,
				Sensitive:           true,
				Validators: []validator.String{
					stringvalidator.ConflictsWith(path.MatchRoot("password_wo")),
				},
			},
			"password_wo": schema.StringAttribute{
				MarkdownDescription: "The user password. This field is write-only and is never stored in state. Requires Terraform 1.11 or later.",
				Optional:            true,
				WriteOnly:           true,
				Validators: []validator.String{
					stringvalidator.ConflictsWith(path.MatchRoot("password")),
					stringvalidator.AlsoRequires(path.MatchRoot("password_wo_version")),
				},
			},
			"password_wo_version": schema.StringAttribute{
				MarkdownDescription: "Triggers update of `password_wo` write-only. For more info see [updating write-only attributes](https://developer.hashicorp.com/terraform/language/manage-sensitive-data/write-only).",
				Optional:            true,
				Validators: []validator.String{
					stringvalidator.AlsoRequires(path.MatchRoot("password_wo")),
				},
			},
		},
	}
}

func (r *userResource) ConfigValidators(_ context.Context) []resource.ConfigValidator {
	return []resource.ConfigValidator{
		resourcevalidator.ExactlyOneOf(
			path.MatchRoot("password"),
			path.MatchRoot("password_wo"),
		),
	}
}

// resolvePassword returns the password to send: the configured password if set,
// otherwise the write-only password_wo value from config.
func (r *userResource) resolvePassword(ctx context.Context, password types.String, config tfsdk.Config, diags *diag.Diagnostics) string {
	if !password.IsNull() && password.ValueString() != "" {
		return password.ValueString()
	}
	var pwWO types.String
	diags.Append(config.GetAttribute(ctx, path.Root("password_wo"), &pwWO)...)
	if diags.HasError() || pwWO.IsNull() || pwWO.IsUnknown() {
		return ""
	}
	return pwWO.ValueString()
}

func (r *userResource) Configure(_ context.Context, req resource.ConfigureRequest, resp *resource.ConfigureResponse) {
	if req.ProviderData == nil {
		return
	}

	cfg, ok := req.ProviderData.(client.ProviderConfig)
	if !ok {
		resp.Diagnostics.AddError(
			"Unexpected Resource Configure Type",
			fmt.Sprintf("Expected client.ProviderConfig, got: %T. Please report this issue to the provider developers.", req.ProviderData),
		)
		return
	}

	r.config = cfg
	resp.Diagnostics.Append(authManagerDiagnostics(cfg)...)
}

func (r *userResource) Create(ctx context.Context, req resource.CreateRequest, resp *resource.CreateResponse) {
	var plan userResourceModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	if resp.Diagnostics.HasError() {
		return
	}

	email := plan.Email.ValueString()
	firstName := plan.FirstName.ValueString()
	lastName := plan.LastName.ValueString()
	username := plan.Username.ValueString()
	password := r.resolvePassword(ctx, plan.Password, req.Config, &resp.Diagnostics)
	if resp.Diagnostics.HasError() {
		return
	}

	_, httpResp, err := r.config.AuthManagerApiClient.UserApi.PostUser(r.config.AuthManagerAuthContext).User(airflow.User{
		Email:     &email,
		FirstName: &firstName,
		LastName:  &lastName,
		Username:  &username,
		Password:  &password,
		Roles:     expandUserRoles(plan.Roles),
	}).Execute()
	if err != nil {
		resp.Diagnostics.AddError("Failed to create Airflow user", clientError("create", email, httpResp, err))
		return
	}

	plan.ID = types.StringValue(username)
	if found := r.readComputedInto(&plan, &resp.Diagnostics); resp.Diagnostics.HasError() {
		return
	} else if !found {
		resp.Diagnostics.AddError("Failed to read Airflow user after create", fmt.Sprintf("user %q not found immediately after creation", username))
		return
	}

	resp.Diagnostics.Append(resp.State.Set(ctx, &plan)...)
	resp.Diagnostics.Append(resp.Identity.Set(ctx, userIdentity(plan.ID))...)
}

func (r *userResource) Read(ctx context.Context, req resource.ReadRequest, resp *resource.ReadResponse) {
	var state userResourceModel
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
		resp.Diagnostics.Append(resp.Identity.Set(ctx, userIdentity(state.ID))...)
		resp.State.RemoveResource(ctx)
		return
	}

	resp.Diagnostics.Append(resp.State.Set(ctx, &state)...)
	resp.Diagnostics.Append(resp.Identity.Set(ctx, userIdentity(state.ID))...)
}

func (r *userResource) Update(ctx context.Context, req resource.UpdateRequest, resp *resource.UpdateResponse) {
	var plan, state userResourceModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}

	email := plan.Email.ValueString()
	firstName := plan.FirstName.ValueString()
	lastName := plan.LastName.ValueString()
	username := plan.ID.ValueString()

	// Only send the password when it actually changed: a configured `password`,
	// or a `password_wo` rotation signalled by a bumped password_wo_version.
	// Otherwise leave it nil so the existing password is preserved.
	var passwordPtr *string
	if !plan.Password.IsNull() && plan.Password.ValueString() != "" {
		pw := plan.Password.ValueString()
		passwordPtr = &pw
	} else if !plan.PasswordWOVersion.Equal(state.PasswordWOVersion) {
		if pw := r.resolvePassword(ctx, plan.Password, req.Config, &resp.Diagnostics); pw != "" {
			passwordPtr = &pw
		}
	}
	if resp.Diagnostics.HasError() {
		return
	}

	_, httpResp, err := r.config.AuthManagerApiClient.UserApi.PatchUser(r.config.AuthManagerAuthContext, username).User(airflow.User{
		Email:     &email,
		FirstName: &firstName,
		LastName:  &lastName,
		Password:  passwordPtr,
		Roles:     expandUserRoles(plan.Roles),
		Username:  &username,
	}).Execute()
	if err != nil {
		resp.Diagnostics.AddError("Failed to update Airflow user", clientError("update", email, httpResp, err))
		return
	}

	if found := r.readComputedInto(&plan, &resp.Diagnostics); resp.Diagnostics.HasError() {
		return
	} else if !found {
		// Terraform before 1.12 sends no prior identity, and the framework
		// rejects a read without one even when the resource is gone.
		resp.Diagnostics.Append(resp.Identity.Set(ctx, userIdentity(plan.ID))...)
		resp.State.RemoveResource(ctx)
		return
	}

	resp.Diagnostics.Append(resp.State.Set(ctx, &plan)...)
	resp.Diagnostics.Append(resp.Identity.Set(ctx, userIdentity(plan.ID))...)
}

func (r *userResource) Delete(ctx context.Context, req resource.DeleteRequest, resp *resource.DeleteResponse) {
	var state userResourceModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}

	username := state.ID.ValueString()
	httpResp, err := r.config.AuthManagerApiClient.UserApi.DeleteUser(r.config.AuthManagerAuthContext, username).Execute()
	if err != nil {
		if httpResp != nil && httpResp.StatusCode == http.StatusNotFound {
			return
		}
		resp.Diagnostics.AddError("Failed to delete Airflow user", clientError("delete", username, httpResp, err))
	}
}

// userIdentityModel is the resource identity for airflow_user.
type userIdentityModel struct {
	Username types.String `tfsdk:"username"`
}

func (r *userResource) IdentitySchema(_ context.Context, _ resource.IdentitySchemaRequest, resp *resource.IdentitySchemaResponse) {
	resp.IdentitySchema = identityschema.Schema{
		Attributes: map[string]identityschema.Attribute{
			"username": identityschema.StringAttribute{
				RequiredForImport: true,
				Description:       "The username.",
			},
		},
	}
}

// userIdentity builds the resource identity from the resource ID.
func userIdentity(id types.String) userIdentityModel {
	return userIdentityModel{Username: id}
}

func (r *userResource) ImportState(ctx context.Context, req resource.ImportStateRequest, resp *resource.ImportStateResponse) {
	resource.ImportStatePassthroughWithIdentity(ctx, path.Root("id"), path.Root("username"), req, resp)
}

// readComputedInto refreshes only the computed attributes of m and keeps the
// planned values; see roleResource.Create.
func (r *userResource) readComputedInto(m *userResourceModel, diags *diag.Diagnostics) (found bool) {
	remote := *m
	if found = r.readInto(&remote, diags); !found {
		return false
	}

	m.Active = remote.Active
	m.FailedLoginCount = remote.FailedLoginCount
	m.LoginCount = remote.LoginCount
	return true
}

// readInto fetches the user identified by m.ID and populates m. The password is
// never returned by the API, so the existing model value is preserved. Returns
// false (without adding diagnostics) when the user no longer exists.
func (r *userResource) readInto(m *userResourceModel, diags *diag.Diagnostics) (found bool) {
	id := m.ID.ValueString()

	user, httpResp, err := r.config.AuthManagerApiClient.UserApi.GetUser(r.config.AuthManagerAuthContext, id).Execute()
	if httpResp != nil && httpResp.StatusCode == http.StatusNotFound {
		return false
	}
	if err != nil {
		diags.AddError("Failed to read Airflow user", clientError("read", id, httpResp, err))
		return false
	}

	m.Active = types.BoolValue(user.GetActive())
	m.Email = types.StringValue(user.GetEmail())
	m.FailedLoginCount = types.Int64Value(int64(user.GetFailedLoginCount()))
	m.FirstName = types.StringValue(user.GetFirstName())
	m.LastName = types.StringValue(user.GetLastName())
	m.LoginCount = types.StringValue(user.GetLastLogin())
	m.Username = types.StringValue(user.GetUsername())
	m.Roles = flattenUserRoles(user.Roles)
	// password is intentionally not set: the API does not return it.

	return true
}

func expandUserRoles(roles []string) []airflow.UserCollectionItemRoles {
	if len(roles) == 0 {
		return nil
	}

	apiObjects := make([]airflow.UserCollectionItemRoles, 0, len(roles))
	for _, name := range roles {
		n := name
		apiObjects = append(apiObjects, airflow.UserCollectionItemRoles{Name: &n})
	}

	return apiObjects
}

func flattenUserRoles(apiObjects []airflow.UserCollectionItemRoles) []string {
	roles := make([]string, 0, len(apiObjects))
	for _, v := range apiObjects {
		roles = append(roles, v.GetName())
	}

	return roles
}
