export class FozzyClient {
  constructor(baseUrl) {
    this.baseUrl = baseUrl.replace(/\/+$/, "");
  }

  async request(payload) {
    const res = await fetch(`${this.baseUrl}/v1/request`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify(payload),
    });
    if (!res.ok) throw new Error(`request failed: ${res.status}`);
    return res.json();
  }
}
