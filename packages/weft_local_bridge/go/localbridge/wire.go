package localbridge

import (
	"maunium.net/go/mautrix/bridgev2"
)

// The types below reproduce the bridgev2 provisioning API **v3** JSON shape
// (localizable text as plain strings), which is what weft_bridges'
// LoginStep.fromJson / BridgeLogin parsing already understands. Mirrors the
// unexported helpers in mautrix-go's bridgev2/matrix/provisioning_v3.go.

type WireLoginFlow struct {
	bridgev2.LoginFlow
	Name        string `json:"name"`
	Description string `json:"description"`
}

type WireLoginStep struct {
	*bridgev2.LoginStep
	LoginID         string                    `json:"login_id"`
	Instructions    string                    `json:"instructions"`
	UserInputParams *WireLoginUserInputParams `json:"user_input,omitzero"`
}

type WireLoginUserInputParams struct {
	*bridgev2.LoginUserInputParams
	Fields []WireLoginInputDataField `json:"fields"`
}

type WireLoginInputDataField struct {
	*bridgev2.LoginInputDataField
	Name        string   `json:"name"`
	Description string   `json:"description"`
	Placeholder string   `json:"placeholder,omitempty"`
	Options     []string `json:"options,omitempty"`
}

type WireLogin struct {
	ID    string `json:"id"`
	Name  string `json:"name"`
	State any    `json:"state"`
}

type WireWhoami struct {
	Network    bridgev2.BridgeName `json:"network"`
	LoginFlows []WireLoginFlow     `json:"login_flows"`
	Logins     []WireLogin         `json:"logins"`
}

func ToWireFlows(flows []bridgev2.LoginFlow) []WireLoginFlow {
	out := make([]WireLoginFlow, len(flows))
	for i, f := range flows {
		out[i] = WireLoginFlow{LoginFlow: f, Name: f.Name.Text, Description: f.Description.Text}
	}
	return out
}

func ToWireStep(loginID string, step *bridgev2.LoginStep) *WireLoginStep {
	if step == nil {
		return nil
	}
	out := &WireLoginStep{LoginStep: step, LoginID: loginID, Instructions: step.Instructions.Text}
	if step.UserInputParams != nil {
		fields := make([]WireLoginInputDataField, len(step.UserInputParams.Fields))
		for i := range step.UserInputParams.Fields {
			f := &step.UserInputParams.Fields[i]
			var options []string
			for _, opt := range f.Options {
				options = append(options, opt.Value)
			}
			fields[i] = WireLoginInputDataField{
				LoginInputDataField: f,
				Name:                f.Name.Text,
				Description:         f.Description.Text,
				Placeholder:         f.Placeholder.Text,
				Options:             options,
			}
		}
		out.UserInputParams = &WireLoginUserInputParams{LoginUserInputParams: step.UserInputParams, Fields: fields}
	}
	return out
}

func (r *Runtime) Whoami() *WireWhoami {
	resp := &WireWhoami{
		Network:    r.TG.GetName(),
		LoginFlows: ToWireFlows(r.LoginFlows()),
		Logins:     []WireLogin{},
	}
	for _, ul := range r.User.GetUserLogins() {
		resp.Logins = append(resp.Logins, WireLogin{
			ID:    string(ul.ID),
			Name:  ul.RemoteName,
			State: ul.BridgeState.GetPrevUnsent(),
		})
	}
	return resp
}
