package manage

import (
	"encoding/json"
	"net/http"

	"staragent/server/internal/document"
	"staragent/server/internal/httpapi"
)

// confirmRequest 是 POST /manage/document/strategy/confirm 的请求体。
// 前端会把数字转成字符串，所以 ID 和步骤编号都用 flexID 接收。
type confirmRequest struct {
	DocumentID  flexID               `json:"documentId"`
	BasePlanID  flexID               `json:"basePlanId"`
	AdjustNote  string               `json:"adjustNote"`
	OperatorID  flexID               `json:"operatorId"`
	ParentSteps []confirmStepRequest `json:"parentSteps"`
	ChildSteps  []confirmStepRequest `json:"childSteps"`
}

type confirmStepRequest struct {
	StepNo       flexID `json:"stepNo"`
	StrategyType flexID `json:"strategyType"`
}

// ConfirmStrategy 处理 POST /manage/document/strategy/confirm。
// 它只负责解析请求、调用服务层，再按统一格式写回 JSON。
func ConfirmStrategy(service *document.Service) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var request confirmRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			httpapi.Write(w, httpapi.SystemError())
			return
		}
		// 前端传来的 ID 和步骤编号可能是字符串，这里转成服务层使用的整数。
		result, err := service.ConfirmStrategy(r.Context(), document.StrategyConfirmRequest{
			DocumentID:  int64(request.DocumentID),
			BasePlanID:  int64(request.BasePlanID),
			AdjustNote:  request.AdjustNote,
			OperatorID:  int64(request.OperatorID),
			ParentSteps: toConfirmSteps(request.ParentSteps),
			ChildSteps:  toConfirmSteps(request.ChildSteps),
		})
		writeQuery(w, result, err)
	}
}

// toConfirmSteps 把 HTTP 请求里的步骤，转成服务层使用的步骤结构。
func toConfirmSteps(steps []confirmStepRequest) []document.StrategyConfirmStep {
	result := make([]document.StrategyConfirmStep, 0, len(steps))
	for _, step := range steps {
		result = append(result, document.StrategyConfirmStep{
			StepNo:       int(step.StepNo),
			StrategyType: int(step.StrategyType),
		})
	}
	return result
}
