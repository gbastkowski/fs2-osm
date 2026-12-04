package fs2.osm
package core

import cats.effect.*
import fs2.*
import fs2.io.readInputStream
import weaver.*

object FindNodeSpec extends SimpleIOSuite {
  // Reading the resource is a side effect, so every test gets its own stream.
  private def bremen = readInputStream(IO(getClass.getResourceAsStream("/bremen-20240408.osm.pbf")), 1024, closeAfterUse = true)

  test("finds a node by its id") {
    // 125803 is the fifth node of the first dense block, so that id is only
    // correct if the delta decoding is.
    val entities = bremen.through(OsmEntityDecoder.pipe)
    for found <- entities.find(_.osmId == 125803L).compile.toList
    yield
      val nodes = found.collect { case n: Node => n }
      expect.all(
        found.sizeIs == 1,
        nodes.sizeIs == 1,
        nodes.headOption.map(_.coordinate) == Some(Coordinate(8.777624, 53.0664078))
      )
  }
}
