package fwprovider

import (
	"context"

	"github.com/hashicorp/terraform-plugin-framework/diag"
	"github.com/hashicorp/terraform-plugin-framework/path"
	"github.com/hashicorp/terraform-plugin-framework/tfsdk"
	"github.com/hashicorp/terraform-plugin-framework/types"
)

// writeOnly reads a write-only attribute (such as password_wo) from config.
// Write-only values are never in plan or state, only in config. Returns ""
// when the attribute is null or unknown, or on error.
func writeOnly(ctx context.Context, config tfsdk.Config, attr string, diags *diag.Diagnostics) string {
	var v types.String
	diags.Append(config.GetAttribute(ctx, path.Root(attr), &v)...)
	if diags.HasError() || v.IsNull() || v.IsUnknown() {
		return ""
	}
	return v.ValueString()
}

// valueOrWriteOnly returns the value to send: v if set, otherwise the
// write-only attribute woAttr from config.
func valueOrWriteOnly(ctx context.Context, v types.String, config tfsdk.Config, woAttr string, diags *diag.Diagnostics) string {
	if !v.IsNull() && v.ValueString() != "" {
		return v.ValueString()
	}
	return writeOnly(ctx, config, woAttr, diags)
}
