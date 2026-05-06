# PSUSU--kolokvijum1

## Fajlovi na master grani

## Pokretanje testova i code coverage

Brisanje starih i dodavanje novih test coverage-a:

dotnet test --collect:"XPlat Code Coverage"
reportgenerator -reports:"**/coverage.cobertura.xml" -targetdir:"coveragereport" -reporttypes:Html
