package fs2.osm
package postgres

import cats.effect.*
import cats.implicits.*
import doobie.*
import doobie.implicits.*
import weaver.*
import com.opentable.db.postgres.embedded.EmbeddedPostgres
import org.testcontainers.utility.DockerImageName
import fs2.osm.telemetry.Telemetry

object WaterFeatureSpec extends IOSuite {
  import WaterFeature.*
  import Schema.*

  override type Res = Transactor[IO]
  override def sharedResource: Resource[IO, Res] = {
    // embedded PostGIS per suite, same as HighwayFeatureSpec; no local DB needed
    val conn = Resource.make(IO(EmbeddedPostgres
      .builder()
      .setImage(DockerImageName.parse("postgis/postgis"))
      .start()
      .getPostgresDatabase()
      .getConnection()))(c => IO(c.close()))
    for
      c  <- conn
      xa  = Transactor.fromConnection[IO](c, logHandler = Option.empty)
      // same schema setup as HighwayFeatureSpec: ways/nodes plus this feature's tables
      _  <- Resource.eval(new PostgresExporter[IO](features = List(WaterFeature), Telemetry.noop, xa).initSchema)
    yield xa
  }

  // TODO: re-enable once fixture data is loaded (expects 2418 waters, DB is empty in CI)
  // test("simple waters from ways") { xa =>
  //   for summary <- WaterFeature.run(xa).compile.toList
  //   yield expect(summary.head == ("waters", 2418))
  // }
}
