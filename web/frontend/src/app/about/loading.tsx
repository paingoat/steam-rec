import { CardsSkeleton } from "@/components/Skeleton";

// About đọc bảng model từ GET /api/models (manifest): cần ranh giới Suspense khi chờ dữ liệu
export default function Loading() {
  return <CardsSkeleton />;
}
