package fwprovider

import (
	"testing"

	"github.com/hashicorp/terraform-plugin-framework/types"
)

func TestBoolOrEnv(t *testing.T) {
	const key = "AIRFLOW_TEST_BOOL_OR_ENV"
	cases := []struct {
		name    string
		v       types.Bool
		env     string
		want    bool
		wantErr bool
	}{
		{name: "config wins", v: types.BoolValue(true), env: "false", want: true},
		{name: "env true", v: types.BoolNull(), env: "true", want: true},
		{name: "unset", v: types.BoolNull(), env: "", want: false},
		{name: "invalid env", v: types.BoolNull(), env: "yes", wantErr: true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Setenv(key, c.env)
			got, err := boolOrEnv(c.v, key)
			if (err != nil) != c.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, c.wantErr)
			}
			if got != c.want {
				t.Errorf("got %v, want %v", got, c.want)
			}
		})
	}
}

func TestRedactURL(t *testing.T) {
	if got := redactURL("https://admin:s3cret@airflow.example.com/"); got != "https://admin:xxxxx@airflow.example.com/" {
		t.Errorf("redactURL = %q", got)
	}
}
