import nodemailer from "nodemailer";

// Email to program hosts (their upload link and sign-in codes), sent through the SMTP server in
// the SMTP_* settings. Without SMTP_HOST, nothing can be sent and the studio says so.
export function createMailer(env = process.env) {
  const host = env.SMTP_HOST;
  const port = Number(env.SMTP_PORT) || 587;
  const from = env.SMTP_FROM || env.SMTP_USER;
  const transport = host
    ? nodemailer.createTransport({
      host,
      port,
      // Port 465 is TLS from the start; the others upgrade with STARTTLS, which is then required.
      secure: env.SMTP_SECURE ? env.SMTP_SECURE === "true" : port === 465,
      // Only a relay on the same private network (or a local test server) should turn this off.
      requireTLS: env.SMTP_REQUIRE_TLS !== "false",
      auth: env.SMTP_USER ? { user: env.SMTP_USER, pass: env.SMTP_PASS || "" } : undefined,
      connectionTimeout: 15000,
      greetingTimeout: 15000,
      socketTimeout: 30000,
    })
    : null;

  return {
    configured: Boolean(transport && from),
    async send({ to, subject, text, html }) {
      if (!transport || !from) throw new Error("Email isn't set up on the server (SMTP_HOST, SMTP_FROM)");
      await transport.sendMail({ from, to, subject, text, html });
    },
  };
}

const escapeHtml = (value) => String(value).replace(/[&<>"']/g, (char) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[char]);

function layout(paragraphs, button) {
  const body = paragraphs.map((line) => `<p style="margin:0 0 14px;font:15px/1.5 Arial,sans-serif;color:#1d2a24">${line}</p>`).join("");
  const action = button
    ? `<p style="margin:22px 0"><a href="${escapeHtml(button.url)}" style="display:inline-block;padding:12px 20px;background:#1f7a5a;color:#ffffff;text-decoration:none;border-radius:4px;font:bold 14px Arial,sans-serif">${escapeHtml(button.label)}</a></p>`
    : "";
  return `<!DOCTYPE html><html><body style="margin:0;padding:24px;background:#f3f6f4"><div style="max-width:520px;margin:0 auto;padding:24px;background:#ffffff;border-radius:8px">${body}${action}<p style="margin:18px 0 0;font:12px/1.5 Arial,sans-serif;color:#6b7a73">GGTV</p></div></body></html>`;
}

export function inviteEmail({ title, link, schedule }) {
  const safeTitle = escapeHtml(title);
  return {
    subject: `Upload your program for GGTV: ${title}`,
    text: [
      `You're the host of "${title}" on GGTV (${schedule}).`,
      "",
      "Use this link to upload each episode before it airs:",
      link,
      "",
      "When you open it, we'll email you a 6-digit code to sign in. Keep this link private: it is yours alone.",
    ].join("\n"),
    html: layout([
      `You're the host of <strong>${safeTitle}</strong> on GGTV (${escapeHtml(schedule)}).`,
      "Use the button below to upload each episode before it airs. When you open it, we'll email you a 6-digit code to sign in.",
      "Keep this link private: it is yours alone.",
    ], { url: link, label: "Open my upload page" }),
  };
}

export function codeEmail({ title, code, minutes }) {
  return {
    subject: `${code} is your GGTV sign-in code`,
    text: `Your code to sign in and upload "${title}" is ${code}.\n\nIt works once, for ${minutes} minutes. If you didn't ask for it, you can ignore this email.`,
    html: layout([
      `Your code to sign in and upload <strong>${escapeHtml(title)}</strong>:`,
      `<span style="font:bold 30px/1.2 'Courier New',monospace;letter-spacing:6px">${escapeHtml(code)}</span>`,
      `It works once, for ${minutes} minutes. If you didn't ask for it, you can ignore this email.`,
    ]),
  };
}
