#!/usr/bin/env bash
R=/home/mbkkt/data/codec/results
T=/home/mbkkt/data/codec/tools
run() {
	MACHINE_WHO=codec timeout 1500 /home/mbkkt/.machine/run bench $T/timed_round.sh "$@"
	echo "$2 exit $?"
}
run $R/timed_pbi1.csv publicbi/Arade_1,publicbi/Bimbo_1,publicbi/CMSprovider_1,publicbi/CityMaxCapita_1,publicbi/CommonGovernment_10,publicbi/Corporations_1,publicbi/Eixo_1,publicbi/Euro2016_1,publicbi/Food_1,publicbi/Generico_1,publicbi/HashTags_1
run $R/timed_pbi2.csv publicbi/Hatred_1,publicbi/IGlocations1_1,publicbi/IGlocations2_1,publicbi/IUBLibrary_1,publicbi/MLB_10,publicbi/MedPayment1_1,publicbi/MedPayment2_1,publicbi/Medicare1_1,publicbi/Medicare2_1,publicbi/Medicare3_1,publicbi/Motos_1,publicbi/MulheresMil_1
run $R/timed_pbi3.csv publicbi/NYC_1,publicbi/PanCreactomy1_1,publicbi/PanCreactomy2_1,publicbi/Physicians_1,publicbi/Provider_1,publicbi/RealEstate1_1,publicbi/RealEstate2_1,publicbi/Redfin1_1,publicbi/Redfin2_1,publicbi/Redfin3_1,publicbi/Redfin4_1
run $R/timed_pbi4.csv publicbi/Rentabilidad_1,publicbi/Romance_1,publicbi/SalariesFrance_10,publicbi/TableroSistemaPenal_1,publicbi/Taxpayer_10,publicbi/Telco_1,publicbi/TrainsUK1_1,publicbi/TrainsUK2_1
run $R/timed_pbi5.csv publicbi/USCensus_1 --columns '[A-Ma-m]*'
run $R/timed_pbi6.csv publicbi/USCensus_1 --columns '[!A-Ma-m]*'
run $R/timed_pbi7.csv publicbi/Uberlandia_1,publicbi/Wins_1,publicbi/YaleLanguages_1
