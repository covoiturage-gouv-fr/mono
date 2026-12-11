"use client";
import { TerritoryLevel } from "@/helpers/territory";
import Link from "next/link";
import { useEffect, useId, useRef } from "react";
import styles from "./TerritoryLevels.module.scss";

const HEIGHT_VAR = "--territory-levels-height";

export default function TerritoryLevels(props: {
  levels: TerritoryLevel[];
  href: (level: TerritoryLevel) => string;
}) {
  const titleId = useId();
  const ref = useRef<HTMLElement>(null);
  // La barre des filtres et le menu latéral collent sous la barre : sa hauteur varie avec le retour à la ligne.
  useEffect(() => {
    const el = ref.current;
    const root = document.documentElement;
    if (!el) return;
    const observer = new ResizeObserver(() => root.style.setProperty(HEIGHT_VAR, `${el.offsetHeight}px`));
    observer.observe(el);
    return () => {
      observer.disconnect();
      root.style.removeProperty(HEIGHT_VAR);
    };
  }, [props.levels.length]);
  if (props.levels.length === 0) return null;
  return (
    <nav ref={ref} className={styles.band} aria-labelledby={titleId}>
      <p id={titleId} className={styles.title}>
        Territoires d&apos;appartenance
      </p>
      <ul className={styles.levels}>
        {props.levels.map((level) => (
          <li key={`${level.type}-${level.code}`}>
            <Link className={styles.level} href={props.href(level)} scroll={false}>
              {level.label}
              <span className="fr-sr-only"> : </span>
              <strong>{level.libelle}</strong>
            </Link>
          </li>
        ))}
      </ul>
    </nav>
  );
}
