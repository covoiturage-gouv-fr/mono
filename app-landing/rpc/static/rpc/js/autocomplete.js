import { searchAddress } from "./address.js";

const MIN_CHARS = 3;
const DEBOUNCE_MS = 250;

// Combobox WAI-ARIA (listbox) sur un champ texte : la saisie libre reste possible.
export function attachAutocomplete(input, { search = searchAddress, label }) {
  const wrapper = document.createElement("div");
  wrapper.className = "rpc-autocomplete";
  input.before(wrapper);
  wrapper.append(input);

  const list = document.createElement("ul");
  list.id = `${input.id}-listbox`;
  list.className = "rpc-autocomplete__list";
  list.setAttribute("role", "listbox");
  list.setAttribute("aria-label", label);
  list.hidden = true;
  wrapper.append(list);

  input.setAttribute("role", "combobox");
  input.setAttribute("aria-autocomplete", "list");
  input.setAttribute("aria-controls", list.id);
  input.setAttribute("aria-expanded", "false");
  input.autocomplete = "off";

  let items = [];
  let active = -1;
  let timer;
  let requestId = 0; // une réponse tardive ne doit pas écraser une recherche plus récente
  let selecting = false;

  const setActive = (index) => {
    active = index;
    list.querySelectorAll("[role=option]").forEach((option, i) => {
      option.setAttribute("aria-selected", String(i === index));
    });
    if (index >= 0) input.setAttribute("aria-activedescendant", `${list.id}-${index}`);
    else input.removeAttribute("aria-activedescendant");
    list.children[index]?.scrollIntoView({ block: "nearest" });
  };

  const setOpen = (open) => {
    list.hidden = !open;
    input.setAttribute("aria-expanded", String(open));
    if (!open) setActive(-1);
  };

  const render = (labels) => {
    items = labels;
    list.replaceChildren(
      ...labels.map((text, i) => {
        const option = document.createElement("li");
        option.id = `${list.id}-${i}`;
        option.className = "rpc-autocomplete__option";
        option.setAttribute("role", "option");
        option.setAttribute("aria-selected", "false");
        option.textContent = text;
        // mousedown + preventDefault : le champ ne perd pas le focus avant la sélection
        option.addEventListener("mousedown", (event) => {
          event.preventDefault();
          select(text);
        });
        option.addEventListener("mouseenter", () => setActive(i));
        return option;
      }),
    );
  };

  const close = () => {
    requestId++;
    clearTimeout(timer);
    input.removeAttribute("aria-busy");
    render([]);
    setOpen(false);
  };

  function select(text) {
    close();
    input.value = text;
    selecting = true;
    input.dispatchEvent(new Event("input", { bubbles: true }));
    selecting = false;
  }

  input.addEventListener("input", () => {
    if (selecting) return;
    setActive(-1);
    clearTimeout(timer);
    const term = input.value;
    if (term.trim().length < MIN_CHARS) return close();

    input.setAttribute("aria-busy", "true");
    const current = ++requestId;
    timer = setTimeout(async () => {
      const results = await search(term);
      if (current !== requestId) return;
      input.removeAttribute("aria-busy");
      render(results);
      setOpen(results.length > 0);
    }, DEBOUNCE_MS);
  });

  input.addEventListener("keydown", (event) => {
    const open = !list.hidden;
    switch (event.key) {
      case "ArrowDown":
        event.preventDefault();
        if (open) setActive(Math.min(active + 1, items.length - 1));
        else if (items.length) setOpen(true);
        break;
      case "ArrowUp":
        event.preventDefault();
        setActive(Math.max(active - 1, 0));
        break;
      case "Enter":
        // Liste ouverte : Enter choisit l'option active au lieu de soumettre le formulaire.
        if (open) {
          event.preventDefault();
          if (active >= 0) select(items[active]);
        }
        break;
      case "Escape":
        setOpen(false);
        break;
    }
  });

  wrapper.addEventListener("focusout", (event) => {
    if (!wrapper.contains(event.relatedTarget)) setOpen(false);
  });
  document.addEventListener("click", (event) => {
    if (!wrapper.contains(event.target)) setOpen(false);
  });
  input.form?.addEventListener("reset", close);
}
