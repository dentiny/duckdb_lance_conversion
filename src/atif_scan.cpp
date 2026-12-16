#include "atif_scan.hpp"

#include "arrow_source_scan.hpp"
#include "function_metadata.hpp"
#include "lance_conversion.h"
#include "lance_ffi.hpp"
#include "source_options.hpp"
#include "storage_options.hpp"

#include "duckdb/common/file_system.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/main/settings.hpp"

#include <cstring>

namespace duckdb {
namespace {

// A prepared scan can outlive its connection. Lock the weak reference only
// while DuckDB resolves the file and applies secrets scoped to this URI.
using MediaContext = weak_ptr<ClientContext>;

void ReadMedia(ClientContext &context, const char *uri, LanceAtifMediaBuffer *buffer) {
	// A missing provider can fall back to OpenDAL. Never retry an actual
	// DuckDB read failure with a different set of credentials.
	string extension;
	if (FileSystem::IsRemoteFile(uri, extension) && !context.db->ExtensionIsLoaded(extension)) {
		return;
	}
	auto &fs = FileSystem::GetFileSystem(context);
	auto file = fs.OpenFile(uri, FileFlags::FILE_FLAGS_READ);
	auto size = file->GetFileSize();
	auto data = lance_atif_media_buffer(buffer, size);
	if (data && size) {
		file->Read(data, size, 0);
	}
}

unique_ptr<FunctionData> BindAtif(ClientContext &context, TableFunctionBindInput &input,
                                  vector<LogicalType> &return_types, vector<Identifier> &names) {
	RejectNullParameters("read_atif", "path", input);
	// Trajectories must keep their file order, which DuckDB may otherwise reorder across threads.
	if (!Settings::Get<PreserveInsertionOrderSetting>(context)) {
		throw BinderException("read_atif requires preserve_insertion_order = true");
	}
	auto path = input.inputs[0].GetValue<string>();
	string format;
	auto format_entry = input.named_parameters.find("format");
	if (format_entry != input.named_parameters.end()) {
		format = format_entry->second.GetValue<string>();
	}
	unique_ptr<LanceS3Options> s3;
	if (StringUtil::CIStartsWith(path, "s3://")) {
		s3 = ReadS3Options(context, path);
	} else if (FileSystem::IsRemoteFile(path) && !StringUtil::CIStartsWith(path, "http://") &&
	           !StringUtil::CIStartsWith(path, "https://")) {
		throw BinderException("read_atif supports only local, s3://, and http(s):// paths");
	}

	auto opendal_config = ReadOpendalConfig(context);
	SourceStreamFactory *factory = nullptr;
	LanceAtifMediaReader media {};
	media.context = new MediaContext(context.shared_from_this());
	media.read = [](void *state, const char *uri, LanceAtifMediaBuffer *buffer) noexcept {
		auto client = static_cast<MediaContext *>(state)->lock();
		if (!client) {
			return lance_atif_media_error(buffer, "ATIF media connection closed");
		}
		// DuckDB I/O exceptions must not unwind into Rust.
		try {
			ReadMedia(*client, uri, buffer);
		} catch (const std::exception &ex) {
			lance_atif_media_error(buffer, std::strchr(uri, '?') ? "Failed to read signed media URL" : ex.what());
		} catch (...) {
			lance_atif_media_error(buffer, "DuckDB media read failed");
		}
	};
	media.destroy = [](void *state) {
		delete static_cast<MediaContext *>(state);
	};
	ThrowIfLanceError(lance_atif_open(path.c_str(), format.empty() ? nullptr : format.c_str(),
	                                  s3 ? &s3->config : nullptr, &opendal_config, media, &factory),
	                  "ATIF reader");
	return BindSourceStream(context, factory, return_types, names);
}

} // namespace

void RegisterAtifScanFunction(ExtensionLoader &loader) {
	auto function = SourceStreamTableFunction("read_atif", BindAtif);
	function.GetSignature().WithTypedKwargs("options",
	                                        [](TypedKwargs &options) { options.Add("format", LogicalType::VARCHAR); });
	RegisterTableFunctionWithMetadata(
	    loader, std::move(function),
	    /*parameter_names=*/ {"path", "format"},
	    /*description=*/
	    "Reads ATIF agent trajectories from a local, S3, or HTTP(S) JSON or JSONL file, optionally gzipped, embedding "
	    "referenced media.",
	    /*examples=*/ {"SELECT * FROM read_atif('trajectories.jsonl');"},
	    /*categories=*/ {"lance_conversion", "reader"});
}

} // namespace duckdb
