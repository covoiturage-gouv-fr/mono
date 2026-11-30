"use client";
import { ReactNode, useEffect, useRef, useState } from "react";
import Cadre from "./Cadre";

/**
 * N'affiche son contenu (carte, graphique coûteux) qu'à l'approche de l'écran.
 * D'ici là : le cadre avec son titre, pour garder la structure des titres.
 */
export default function ChargementDiffere(props: { title: string; hauteur?: string; children: ReactNode }) {
  const ref = useRef<HTMLDivElement>(null);
  const [visible, setVisible] = useState(() => typeof IntersectionObserver === "undefined");

  useEffect(() => {
    if (visible || !ref.current) return;
    const observer = new IntersectionObserver(
      (entries) => {
        if (entries.some((e) => e.isIntersecting)) {
          setVisible(true);
          observer.disconnect();
        }
      },
      // Marge courte : une marge large déclenche aussi le bloc suivant dès l'arrivée sur la page.
      { rootMargin: "0px 0px 100px 0px" },
    );
    observer.observe(ref.current);
    return () => observer.disconnect();
  }, [visible]);

  // Hauteur réservée même après affichage : le contenu commence par un petit message de chargement,
  // la page se tasserait et ferait entrer le bloc suivant dans l'écran (chargement en cascade).
  return (
    <div ref={ref} style={{ minHeight: props.hauteur ?? "60vh" }}>
      {visible ? props.children : <Cadre title={props.title} etat="chargement" />}
    </div>
  );
}
