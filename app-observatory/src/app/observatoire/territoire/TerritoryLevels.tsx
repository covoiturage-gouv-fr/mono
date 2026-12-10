"use client";
import { TerritoryLevel } from "@/helpers/territory";
import Link from "next/link";
import { useId } from "react";
import styles from "./TerritoryLevels.module.scss";

export default function TerritoryLevels(props: {
  levels: TerritoryLevel[];
  href: (level: TerritoryLevel) => string;
}) {
  const titleId = useId();
  if (props.levels.length === 0) return null;
  return (
    <nav className={styles.band} aria-labelledby={titleId}>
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
