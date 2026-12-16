// Remplace l'attribut onclick du gabarit amont notice.html (bloqué par la CSP).
for (const button of document.querySelectorAll("[data-notice-close]")) {
  button.addEventListener("click", () => button.closest(".fr-notice").remove());
}
