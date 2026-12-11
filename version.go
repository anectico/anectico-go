package anectico

const Version = "1.0.0"

const sdkName = "anectico-go"

func sdkHeaders() map[string]string {
	return map[string]string{
		"X-Anectico-SDK-Name":     sdkName,
		"X-Anectico-SDK-Version":  Version,
		"X-Anectico-SDK-Language": "go",
	}
}
