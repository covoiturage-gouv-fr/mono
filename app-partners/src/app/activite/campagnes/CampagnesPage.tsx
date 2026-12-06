"use client";
import { ActiveScopeBadge } from "@/components/common/ActiveScopeBadge";
import LoadError from "@/components/common/LoadError";
import Loading from "@/components/layout/Loading";
import { useCampaignList, useTerritoriesList } from "@/hooks/api";
import { useUrlSearch } from "@/hooks/useUrlSearch";
import { TerritoriesInterface } from "@/interfaces/dataInterface";
import { useAuth } from "@/providers/AuthProvider";
import { fr } from "@codegouvfr/react-dsfr";
import Alert from "@codegouvfr/react-dsfr/Alert";
import Button from "@codegouvfr/react-dsfr/Button";
import Input from "@codegouvfr/react-dsfr/Input";
import Pagination from "@codegouvfr/react-dsfr/Pagination";
import Table from "@codegouvfr/react-dsfr/Table";
import { usePathname, useRouter } from "next/navigation";
import { ReactNode, useEffect, useState } from "react";

export default function TabCampaigns() {
  const [campaignId] = useState<number>();
  const { user } = useAuth();
  const { search, debouncedSearch, onChangeSearch: setSearchValue } = useUrlSearch();
  const router = useRouter();
  const pathname = usePathname();
  const pageSize = 15;
  const [page, setPage] = useState(1);
  const onChangeSearch = (search: string) => {
    setSearchValue(search);
  };

  const { data, loading, error, refetch } = useCampaignList({
    ...(user?.territory_id && { territory_id: user?.territory_id }),
    ...(user?.operator_id && { operator_id: user?.operator_id }),
    ...(debouncedSearch && { search: debouncedSearch }),
  });

  const { data: territoriesData } = useTerritoriesList({
    limit: 200,
    ...(user?.territory_id && { territory_id: user?.territory_id }),
  });

  const territoriesList = () => {
    if (user?.territory_id && territoriesData?.data) {
      return [territoriesData?.data.find((t) => t._id === user?.territory_id)] as TerritoriesInterface["data"];
    }
    return territoriesData?.data ?? [];
  };
  const getIcon = (value: string) => {
    return value === "finished" ? (
      <span className={fr.cx("ri-close-circle-fill", "fr-badge--error")} aria-hidden="true"></span>
    ) : value === "active" ? (
      <span className={fr.cx("ri-verified-badge-fill", "fr-badge--success")} aria-hidden="true"></span>
    ) : (
      value
    );
  };
  const campaigns = Array.isArray(data) ? data : undefined;
  const active = campaigns
    ?.filter((d) => d.status === "active")
    .sort((a, b) => new Date(b.start_date).getTime() - new Date(a.start_date).getTime());

  const others = campaigns
    ?.filter((d) => d.status !== "active")
    .sort((a, b) => new Date(b.start_date).getTime() - new Date(a.start_date).getTime());
  const dataTableFull = [...(active ?? []), ...(others ?? [])].map((d, i) => [
    getIcon(d.status),
    new Date(d.start_date).toLocaleDateString(),
    new Date(d.end_date).toLocaleDateString(),
    territoriesList().find((t) => t._id === Number(d.territory_id))?.name ?? d.territory_id,
    d.name,
    `${(Number(d.incentive_sum) / 100).toLocaleString()} €`,
    `${(Number(d.max_amount) / 100).toLocaleString()} €`,
    <Button
      key={i}
      size="small"
      linkProps={{
        href: "/activite/campagnes/details?id=" + d._id,
      }}
    >
      Détails
    </Button>,
  ]) as ReactNode[][];
  const pageCount = Math.max(1, Math.ceil(dataTableFull.length / pageSize));
  const dataTable = dataTableFull.slice((page - 1) * pageSize, page * pageSize);
  const totalRecords = dataTableFull.length;

  // ⚠️ si les données changent, on revient à la première page
  const [prevTotal, setPrevTotal] = useState(dataTableFull.length);
  if (prevTotal !== dataTableFull.length) {
    setPrevTotal(dataTableFull.length);
    setPage(1);
  }

  const headers = [
    "Statut",
    "Date de début",
    "Date de fin",
    "Territoire",
    "Nom de la campagne",
    "Dépense estimée",
    "Budget",
    "",
  ];

  useEffect(() => {
    if (campaignId) {
      router.push(`/activite/campagnes/details/${campaignId}`);
    } else if (pathname === "/activite") {
      router.push("/activite/campagnes");
    }
  }, [router, campaignId, pathname]);

  return (
    <>
      <div className={fr.cx("fr-mb-2w")}>
        <ActiveScopeBadge />
      </div>
      {!campaignId && !user?.territory_id && (
        <div
          style={{
            display: "flex",
            justifyContent: "space-between",
            alignItems: "flex-end",
            marginBottom: "1rem",
          }}
        >
          <h3 className={fr.cx("fr-callout__title")}>Campagnes d’incitation</h3>
          <Input
            label="Rechercher"
            state={search !== "" ? (totalRecords <= 0 ? "error" : "success") : "default"}
            stateRelatedMessage={totalRecords + " résultats"}
            hintText="Nom de la campagne / Territoire"
            nativeInputProps={{
              type: "text",
              value: search ?? "",
              onChange: (e) => onChangeSearch(e.target.value),
            }}
          />
        </div>
      )}
      {loading ? (
        <Loading />
      ) : error ? (
        <LoadError error={error} label="Les campagnes n'ont pas pu être chargées." onRetry={() => void refetch()} />
      ) : !campaignId && (dataTable.length > 0 || search !== "") ? (
        <>
          <Table data={dataTable} headers={headers} colorVariant="blue-ecume" fixed />
          <div className={fr.cx("fr-grid-row", "fr-mt-5w")}>
            <div className={fr.cx("fr-mx-auto")}>
              <Pagination
                defaultPage={page}
                count={pageCount}
                getPageLinkProps={(value) => ({
                  onClick: () => setPage(value),
                  href: "#",
                })}
                showFirstLast
              />
            </div>
          </div>
        </>
      ) : (
        <Alert
          title={"Pas de campagne en cours"}
          severity="info"
          description={
            <p>
              A date, nous n&apos;effectuons pas le suivi de vos campagnes d&apos;incitations financières,
              n&apos;hésitez pas à nous contacter en cas de besoin. Vous avez par contre accès à la fonctionnalité
              d&apos;export de données.
            </p>
          }
        />
      )}
    </>
  );
}
