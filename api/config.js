export default function handler(request, response) {
  response.setHeader("Cache-Control", "no-store");
  response.status(200).json({
    asrRelayUrl: process.env.PUBLIC_ASR_RELAY_URL || process.env.NEXT_PUBLIC_ASR_RELAY_URL || "",
  });
}
