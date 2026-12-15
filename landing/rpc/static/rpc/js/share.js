// Remplace les attributs onclick du gabarit amont share.html (bloqués par la CSP).
for (const link of document.querySelectorAll("[data-share-popup]")) {
  link.addEventListener("click", (event) => {
    event.preventDefault();
    const features = `toolbar=no,location=yes,status=no,menubar=no,scrollbars=yes,resizable=yes,${link.dataset.sharePopup}`;
    window.open(link.href, link.dataset.shareTitle, features);
  });
}

for (const button of document.querySelectorAll("[data-share-clipboard]")) {
  button.addEventListener("click", () => {
    navigator.clipboard.writeText(window.location).then(() => alert(button.dataset.shareClipboard));
  });
}
