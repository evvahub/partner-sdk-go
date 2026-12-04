package evvapartner

// Version is the SDK release. It is sent as the product version in every User-Agent header.
const Version = "0.1.1"

// userAgentProduct is the product token of the User-Agent header: `evva-partner-sdk-go/<Version>`.
const userAgentProduct = "evva-partner-sdk-go"

func defaultUserAgent() string { return userAgentProduct + "/" + Version }
