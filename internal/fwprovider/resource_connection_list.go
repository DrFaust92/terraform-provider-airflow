package fwprovider

import (
	"context"
	"net/http"

	"github.com/apache/airflow-client-go/airflow"
	"github.com/drfaust92/terraform-provider-airflow/internal/client"
	"github.com/hashicorp/terraform-plugin-framework/diag"
	"github.com/hashicorp/terraform-plugin-framework/list"
	listschema "github.com/hashicorp/terraform-plugin-framework/list/schema"
	"github.com/hashicorp/terraform-plugin-framework/resource"
	"github.com/hashicorp/terraform-plugin-framework/types"
)

var (
	_ list.ListResource              = &connectionListResource{}
	_ list.ListResourceWithConfigure = &connectionListResource{}
)

func newConnectionListResource() list.ListResource {
	return &connectionListResource{}
}

type connectionListResource struct {
	config client.ProviderConfig
}

func (r *connectionListResource) Metadata(_ context.Context, req resource.MetadataRequest, resp *resource.MetadataResponse) {
	resp.TypeName = req.ProviderTypeName + "_connection"
}

func (r *connectionListResource) ListResourceConfigSchema(_ context.Context, _ list.ListResourceSchemaRequest, resp *list.ListResourceSchemaResponse) {
	resp.Schema = listschema.Schema{
		MarkdownDescription: "Lists all Airflow connections. Use with `terraform query` (Terraform 1.14 and later) to enumerate existing connections.",
	}
}

func (r *connectionListResource) Configure(_ context.Context, req resource.ConfigureRequest, resp *resource.ConfigureResponse) {
	cfg, ok := providerConfig(req.ProviderData, &resp.Diagnostics)
	if !ok {
		return
	}
	r.config = cfg
}

func (r *connectionListResource) List(ctx context.Context, req list.ListRequest, stream *list.ListResultsStream) {
	var httpResp *http.Response
	items, err := fetchAllPages(func(limit, offset int32) ([]airflow.ConnectionCollectionItem, error) {
		collection, resp, err := r.config.ApiClient.ConnectionApi.GetConnections(r.config.AuthContext).Limit(limit).Offset(offset).Execute()
		httpResp = resp
		if err != nil {
			return nil, err
		}
		return collection.GetConnections(), nil
	})
	if err != nil {
		var diags diag.Diagnostics
		diags.AddError("Failed to list Airflow connections", clientError("list", "connections", httpResp, err))
		stream.Results = list.ListResultsStreamDiagnostics(diags)
		return
	}

	connections := items
	stream.Results = func(push func(list.ListResult) bool) {
		for _, c := range connections {
			result := req.NewListResult(ctx)
			result.DisplayName = c.GetConnectionId()
			result.Diagnostics.Append(result.Identity.Set(ctx, connectionIdentityModel{ID: types.StringValue(c.GetConnectionId())})...)

			if req.IncludeResource {
				// password / password_wo / extra are not returned by the list
				// endpoint (sensitive), so they are left null.
				m := connectionResourceModel{
					ID:           types.StringValue(c.GetConnectionId()),
					ConnectionID: types.StringValue(c.GetConnectionId()),
					ConnType:     types.StringValue(c.GetConnType()),
				}
				setOptionalString(&m.Description, c.GetDescription())
				setOptionalString(&m.Host, c.GetHost())
				setOptionalString(&m.Login, c.GetLogin())
				setOptionalString(&m.Schema, c.GetSchema())
				if p := c.GetPort(); p != 0 {
					m.Port = types.Int64Value(int64(p))
				}
				result.Diagnostics.Append(result.Resource.Set(ctx, m)...)
			}

			if !push(result) {
				return
			}
		}
	}
}
