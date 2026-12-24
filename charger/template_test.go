package charger

import (
	"context"
	"testing"
	"time"

	"github.com/evcc-io/evcc/api"
	"github.com/evcc-io/evcc/util/templates"
	"github.com/evcc-io/evcc/util/test"
	"go.yaml.in/yaml/v4"
)

var acceptable = []string{
	api.ErrMissingCredentials.Error(),
	api.ErrMissingToken.Error(),
	"invalid plugin source: ...",
	"missing mqtt broker configuration",
	"mqtt not configured",
	"invalid charger type: nrgkick-bluetooth",
	"NRGKick bluetooth is only supported on linux",
	"invalid pin:",
	"hciconfig provided no response",
	"connect: no route to host",
	"connect: connection refused",
	"connector already registered: 1", // ocpp
	"error connecting: Network Error",
	"i/o timeout",
	"loadpoint 1 is not configured", // openWB
	"recv timeout",
	"(Client.Timeout exceeded while awaiting headers)",
	"can only have either uri or device",                                   // modbus
	"connection already registered with different protocol: localhost:502", // modbus
	"sponsorship required, see https://docs.evcc.io/docs/sponsorship",
	"eebus not configured",
	"context deadline exceeded",
	"timeout",                                        // ocpp
	"must have uri and password",                     // Wattpilot
	"either identity or uuid are required",           // Plugchoice
	"unsupported platform",                           // OpenWB Native
	"missing config values: username, password, key", // E3DC
}

func TestTemplates(t *testing.T) {
	templates.TestClass(t, templates.Charger, func(t *testing.T, values map[string]any) {
		t.Helper()

		// cut short connection retries, e.g. em2go retries for 30s
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()

		if _, err := NewFromConfig(ctx, "template", values); err != nil && !test.Acceptable(err, acceptable) {
			t.Log(values)
			t.Error(err)
		}
	})
}

func TestStiebelKNXTemplateOptionalMappings(t *testing.T) {
	tmpl, err := templates.ByName(templates.Charger, "stiebel-lwz-knx")
	if err != nil {
		t.Fatal(err)
	}

	values := tmpl.Defaults(templates.RenderModeUnitTest)
	values["template"] = tmpl.Template
	values["boostga"] = "1/1/1"
	values["dimga"] = "1/1/2"
	values["modega"] = "1/1/3"
	values["tempga"] = "1/1/4"
	values["limittempga"] = "1/1/5"
	values["powerga"] = "1/1/6"

	rendered, _, err := tmpl.RenderResult(templates.Charger, templates.RenderModeInstance, values)
	if err != nil {
		t.Fatal(err)
	}
	var config map[string]any
	if err := yaml.Unmarshal(rendered, &config); err != nil {
		t.Fatalf("invalid rendered KNX template:\n%s\n%v", rendered, err)
	}
	getMode, ok := config["getmode"].(map[string]any)
	if !ok {
		t.Fatal("missing rendered SG Ready mode mapping")
	}
	get, ok := getMode["get"].(map[string]any)
	if !ok {
		t.Fatal("missing rendered KNX status reader")
	}
	if dpt, ok := get["dpt"].(string); !ok || dpt != "5.010" {
		t.Fatalf("unexpected KNX status DPT: %v (param: %#v)", get["dpt"], values["modedpt"])
	}
}
